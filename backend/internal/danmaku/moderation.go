package danmaku

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// word 保存规范化后的违规词及其审核分类。
type word struct{ Term, Category string }

// node 保存 AC 自动机节点的字符转移、失败指针和命中输出。
type node struct {
	Next    map[rune]int
	Failure int
	Output  []int
}

// Moderator 在启动时完整构建，之后不修改，多个连接可并发扫描。
type Moderator struct {
	nodes   []node
	words   []word
	Version string
}

// Match 表示一次违规词命中，位置按审核副本中的 rune 计算。
type Match struct {
	Category   string
	Start, End int
}

// normalizeReview 只处理审核副本；不删除普通空格、标点或表情连接符。
func normalizeReview(value string) string {
	value = norm.NFKC.String(value)
	value = strings.ToLower(value)
	return strings.NewReplacer("\u200b", "", "\ufeff", "").Replace(value)
}

// LoadModerator 打开本地词库并完整构建审核器，读取或格式错误时停止加载。
func LoadModerator(path string) (*Moderator, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("打开审核词库: %w", err)
	}
	defer file.Close()
	return ReadModerator(file)
}

// ReadModerator 校验并规范化词库，构建 Trie 与失败指针，计算固定审核版本。
func ReadModerator(reader io.Reader) (*Moderator, error) {
	scanner := bufio.NewScanner(io.LimitReader(reader, 1024*1024+1))
	scanner.Buffer(make([]byte, 4096), 16*1024)
	moderator := &Moderator{nodes: []node{{Next: make(map[rune]int)}}}
	allowed := map[string]bool{"ABUSE": true, "THREAT": true, "SEXUAL": true, "GAMBLING": true, "FRAUD": true, "ILLEGAL": true}
	seen := make(map[string]bool)
	line, total := 0, 0
	for scanner.Scan() {
		line++
		raw := scanner.Text()
		total += len(raw) + 1
		if total > 1024*1024 {
			return nil, errors.New("词库超过 1 MiB 保护上限")
		}
		if line == 1 && raw == "category\tterm\tsource" {
			continue
		}
		if !utf8.ValidString(raw) {
			return nil, fmt.Errorf("词库第 %d 行不是 UTF-8", line)
		}
		fields := strings.Split(raw, "\t")
		if len(fields) != 3 || !allowed[fields[0]] || strings.TrimSpace(fields[2]) == "" {
			return nil, fmt.Errorf("词库第 %d 行格式无效", line)
		}
		term := normalizeReview(fields[1])
		size := utf8.RuneCountInString(term)
		if term != strings.TrimSpace(term) || size < 2 || size > 100 || seen[term] || len(moderator.words) >= 10000 {
			return nil, fmt.Errorf("词库第 %d 行为空、重复或超出保护上限", line)
		}
		seen[term] = true
		moderator.words = append(moderator.words, word{term, fields[0]})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(moderator.words) == 0 {
		return nil, errors.New("审核词库不能为空")
	}
	// 按规范化词文本排序，使输入行顺序变化时仍能得到稳定审核版本。
	sort.Slice(moderator.words, func(i, j int) bool { return moderator.words[i].Term < moderator.words[j].Term })
	canonical := "nfkc-lower-remove-200b-feff/v1\n"
	for index, item := range moderator.words {
		canonical += item.Category + "\t" + item.Term + "\n"
		state := 0
		for _, ch := range item.Term {
			next, exists := moderator.nodes[state].Next[ch]
			if !exists {
				next = len(moderator.nodes)
				moderator.nodes = append(moderator.nodes, node{Next: make(map[rune]int)})
				moderator.nodes[state].Next[ch] = next
			}
			state = next
		}
		moderator.nodes[state].Output = append(moderator.nodes[state].Output, index)
	}
	sum := sha256.Sum256([]byte(canonical))
	moderator.Version = hex.EncodeToString(sum[:])
	// 按前缀长度逐层构建失败指针，短后缀的匹配结果已可直接继承。
	// 例如词库含 abc 和 bc，读完 abc 时应同时报告这两个词。
	queue := make([]int, 0, len(moderator.nodes))
	for _, next := range moderator.nodes[0].Next {
		queue = append(queue, next)
	}
	for head := 0; head < len(queue); head++ {
		state := queue[head]
		for ch, next := range moderator.nodes[state].Next {
			fallback := moderator.nodes[state].Failure
			for fallback != 0 {
				if _, ok := moderator.nodes[fallback].Next[ch]; ok {
					break
				}
				fallback = moderator.nodes[fallback].Failure
			}
			if target, ok := moderator.nodes[fallback].Next[ch]; ok {
				moderator.nodes[next].Failure = target
			}
			inherited := moderator.nodes[moderator.nodes[next].Failure].Output
			moderator.nodes[next].Output = append(moderator.nodes[next].Output, inherited...)
			queue = append(queue, next)
		}
	}
	return moderator, nil
}

// Check 的索引以规范化副本的 rune 为单位，End 为不包含的右边界。
func (moderator *Moderator) Check(content string) []Match {
	text := []rune(normalizeReview(content))
	state := 0
	var matches []Match
	for index, ch := range text {
		// 当前字符接不上时，沿失败指针尝试已读部分的较短后缀，继续匹配同一个字符。
		for state != 0 {
			if _, ok := moderator.nodes[state].Next[ch]; ok {
				break
			}
			state = moderator.nodes[state].Failure
		}
		if next, ok := moderator.nodes[state].Next[ch]; ok {
			state = next
		}
		for _, output := range moderator.nodes[state].Output {
			item := moderator.words[output]
			matches = append(matches, Match{Category: item.Category, Start: index + 1 - utf8.RuneCountInString(item.Term), End: index + 1})
			if len(matches) >= 200 {
				return matches
			}
		}
	}
	return matches
}
