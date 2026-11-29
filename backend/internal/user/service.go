package user

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrInvalidUsername    = errors.New("用户名须为 3–32 位 ASCII 字母、数字或下划线，并以字母开头")
	ErrInvalidPassword    = errors.New("密码须为 12–128 个字符，且不超过 512 个 UTF-8 字节")
	ErrInvalidCredentials = errors.New("用户名或密码不正确")
	ErrCapacity           = errors.New("当前登录或注册请求较多，请稍后再试")
	ErrUnavailable        = errors.New("数据库暂不可用")
	usernamePattern       = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{2,31}$`)
)

// Service 处理账号注册、登录与当前用户查询，共享密码计算名额。
type Service struct {
	repository *Repository
	passwords  chan struct{}
	dummyHash  string
}

// NewService 按配置建立密码计算名额，并预先生成未知账号校验使用的哈希。
func NewService(repository *Repository, passwordConcurrency int) (*Service, error) {
	if passwordConcurrency < 1 {
		return nil, errors.New("密码计算并发数必须是正整数")
	}
	service := &Service{repository: repository, passwords: make(chan struct{}, passwordConcurrency)}
	// 不存在的账号也做一次正常密码计算，减少通过响应速度判断账号的差异。
	dummyHash, err := service.hashPassword(context.Background(), "livestream-dummy-login")
	if err != nil {
		return nil, err
	}
	service.dummyHash = dummyHash
	return service, nil
}

// normalizeUsername 去除两端普通空格，校验 ASCII 格式后统一转换成小写。
func normalizeUsername(username string) (string, error) {
	username = strings.Trim(username, " ")
	// 先限制 ASCII，再转小写，避免 Unicode 大小写转换扩大合法字符范围。
	if !usernamePattern.MatchString(username) {
		return "", ErrInvalidUsername
	}
	return strings.ToLower(username), nil
}

// validatePassword 校验密码的 UTF-8 编码、字符数与字节数，保留输入中的空格。
func validatePassword(password string) error {
	length := utf8.RuneCountInString(password)
	if !utf8.ValidString(password) || length < 12 || length > 128 || len(password) > 512 {
		return ErrInvalidPassword
	}
	return nil
}

// acquirePasswordSlot 不排队等待；达到计算上限直接让接入层返回 429。
func (s *Service) acquirePasswordSlot(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	select {
	case s.passwords <- struct{}{}:
		return nil
	default:
		return ErrCapacity
	}
}

// Register 校验账号输入并派生密码，计算名额释放后再保存新用户。
func (s *Service) Register(ctx context.Context, username, password string) (User, error) {
	name, err := normalizeUsername(username)
	if err != nil {
		return User{}, err
	}
	if err = validatePassword(password); err != nil {
		return User{}, err
	}
	encoded, err := s.hashPassword(ctx, password)
	if err != nil {
		return User{}, err
	}
	account := User{
		Username: name, PasswordHash: encoded,
		CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	err = s.repository.Create(ctx, &account)
	if errors.Is(err, ErrUsernameExists) {
		return User{}, ErrUsernameExists
	}
	if err != nil {
		return User{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return account, nil
}

// Login 查询账号后用受限的密码计算核对输入，验证成功才返回用户记录。
func (s *Service) Login(ctx context.Context, username, password string) (User, error) {
	name, err := normalizeUsername(username)
	if err != nil || validatePassword(password) != nil {
		return User{}, ErrInvalidCredentials
	}
	account, err := s.repository.FindByUsername(ctx, name)
	missing := errors.Is(err, ErrNotFound)
	if err != nil && !missing {
		return User{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	encoded := account.PasswordHash
	if missing {
		encoded = s.dummyHash
	}
	matched, err := s.verifyPassword(ctx, password, encoded)
	if err != nil {
		return User{}, err
	}
	if err = ctx.Err(); err != nil {
		return User{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if missing || !matched {
		return User{}, ErrInvalidCredentials
	}
	return account, nil
}

// Current 查询当前用户资料，统一处理账号不存在和数据库依赖失败。
func (s *Service) Current(ctx context.Context, id uint64) (User, error) {
	account, err := s.repository.FindByID(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return User{}, ErrNotFound
	}
	if err != nil {
		return User{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return account, nil
}
