package redis

import (
	"context"
	"fmt"
)

var decrementScript = `
local inv = tonumber(redis.call('GET', KEYS[1]))
if not inv or inv <= 0 then
	return 0 
end
redis.call('DECRBY', KEYS[1], ARGV[1])
return 1
`

func DecrementInv(ctx context.Context, itemID string) (bool, error) {
	key := fmt.Sprintf("inventory:%s", itemID)

	result, err := Client.Eval(ctx, decrementScript, []string{key}, 1).Result()
	if err != nil {
		return false, fmt.Errorf("failed to execute lua script: %v", err)
	}

	if result.(int64) == 1 {
		return true, nil
	}

	return false,nil
}