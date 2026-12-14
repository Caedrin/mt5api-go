// Command account reads one account snapshot without placing orders.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/Caedrin/mt5api-go"
)

func main() {
	login, err := strconv.ParseUint(os.Getenv("MT5_LOGIN"), 10, 64)
	page, password := os.Getenv("MT5_URL"), os.Getenv("MT5_PASSWORD")
	if err != nil || login == 0 || page == "" || password == "" {
		log.Fatal("set MT5_URL, MT5_LOGIN and MT5_PASSWORD for a demo account")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mt5.Connect(ctx, mt5.Config{
		Login: login, Password: password,
		WebTerminal: mt5.WebTerminalOptions{URL: page},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	for snapshot := range client.WatchAccount(ctx) {
		if snapshot.Synced && !snapshot.Refreshing && snapshot.Error == "" {
			fmt.Printf("Currency %s, open positions %d\n", snapshot.Currency, len(snapshot.Positions))
			return
		}
	}
	log.Print("no synchronized snapshot received")
}
