package user

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"golang.org/x/crypto/argon2"
)

const passwordParameters = "m=19456,t=2,p=1"

var errInvalidPasswordHash = errors.New("密码哈希格式或参数不受支持")

// hashPassword 生成随机盐并派生密码，返回包含算法参数、盐和哈希的存储文本。
func (s *Service) hashPassword(ctx context.Context, password string) (string, error) {
	salt := make([]byte, 16)
	_, err := rand.Read(salt)
	if err != nil {
		return "", fmt.Errorf("生成密码盐失败: %w", err)
	}
	key, err := s.derivePasswordKey(ctx, password, salt)
	if err != nil {
		return "", err
	}
	saltText := base64.RawStdEncoding.EncodeToString(salt)
	keyText := base64.RawStdEncoding.EncodeToString(key)
	// 参数、随机盐和哈希一起保存，原始密码不入库。
	encoded := "$argon2id$v=19$" + passwordParameters + "$" + saltText + "$" + keyText
	return encoded, nil
}

// verifyPassword 解析已保存的盐与参数，重新派生并以恒定时间比较校验输入密码。
func (s *Service) verifyPassword(ctx context.Context, password, encoded string) (bool, error) {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" || parts[2] != "v=19" {
		return false, errInvalidPasswordHash
	}
	// 只接受当前已支持的参数，避免异常存量数据触发巨额内存分配。
	if parts[3] != passwordParameters {
		return false, errInvalidPasswordHash
	}
	salt, err := base64.RawStdEncoding.Strict().DecodeString(parts[4])
	if err != nil || len(salt) != 16 {
		return false, errInvalidPasswordHash
	}
	expected, err := base64.RawStdEncoding.Strict().DecodeString(parts[5])
	if err != nil || len(expected) != 32 {
		return false, errInvalidPasswordHash
	}
	actual, err := s.derivePasswordKey(ctx, password, salt)
	if err != nil {
		return false, err
	}
	return subtle.ConstantTimeCompare(actual, expected) == 1, nil
}

// derivePasswordKey 在密码计算期间占用一个名额，返回时归还。数据库访问由调用方另行完成。
func (s *Service) derivePasswordKey(ctx context.Context, password string, salt []byte) ([]byte, error) {
	if err := s.acquirePasswordSlot(ctx); err != nil {
		return nil, err
	}
	// 派生函数返回时立即归还名额，后续编码和数据库访问可独立执行。
	defer func() { <-s.passwords }()
	key := argon2.IDKey([]byte(password), salt, 2, 19456, 1, 32)
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return key, nil
}
