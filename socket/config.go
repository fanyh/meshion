package socket

import "time"

const defaultTimeout = 10 * time.Second

type Config struct {
	Addr    string
	Timeout time.Duration // 拨号期限、单次写熔断、Close 的排空总期限；0 = 10s
}

func (c Config) timeout() time.Duration {
	if c.Timeout > 0 {
		return c.Timeout
	}
	return defaultTimeout
}

func (c Config) check() error {
	if c.Addr == "" {
		return ErrNoAddr
	}
	return nil
}
