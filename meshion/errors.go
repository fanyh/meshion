package meshion

import "errors"

var (
	ErrNoService  = errors.New("meshion: no such service")
	ErrTimeout    = errors.New("meshion: call timeout")
	ErrCallFailed = errors.New("meshion: call failed")
	ErrClosed     = errors.New("meshion: not running")
	ErrNewPanic   = errors.New("meshion: panic in New")

	ErrAliasEmpty    = errors.New("meshion: alias unsupport empty")
	ErrAliasRepeated = errors.New("meshion: alias name has repeated")
	ErrAliasOnce     = errors.New("meshion: alias only once")
)
