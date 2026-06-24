package limiter

import (
	"errors"
)

var (
	ErrOverLoad = errors.New("Server is at max capacity")
	slotChannel chan struct{}
)

func Init(maxConcurrent int) {
	slotChannel = make(chan struct{}, maxConcurrent)
}

func Acquire() error {
	select {
	case slotChannel <- struct{}{}:
		return nil
	default:
		return ErrOverLoad
	}
}

func Release() {
	<-slotChannel
}