package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

type Config struct {
	values map[string]string
}

func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()

	values := make(map[string]string)
	scanner := bufio.NewScanner(f)
	lineNum := 0

	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())

		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		k, v, found := strings.Cut(line, "=")
		if !found {
			return nil, fmt.Errorf("line %d: expected key = value, got %q", lineNum, line)
		}

		values[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	return &Config{values: values}, nil
}

func (c *Config) Get(key string) (string, bool) {
	v, ok := c.values[key]
	return v, ok
}

func (c *Config) MustGet(key string) string {
	v, ok := c.values[key]
	if !ok {
		panic(fmt.Sprintf("config key %q not found", key))
	}
	return v
}
