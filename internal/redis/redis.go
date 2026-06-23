package redis

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
)

var Client *redis.Client

func InitRedis() error {
	Client = redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
		Password: "",
		DB: 0,
		PoolSize: 1000,
	})

	ctx := context.Background()

	_,err := Client.Ping(ctx).Result()
	if err != nil{
		return fmt.Errorf("Failed to connect with redis: %s", err)
	}

	fmt.Println("✅Redis connected successfully")
	return nil
}