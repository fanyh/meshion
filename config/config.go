// Package config 读 yaml 文件转成 map,查询/断言归业务。
package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

func Read(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	m := map[string]any{}
	if err := yaml.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return m, nil
}
