package main

import (
	"context"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// playerDoc is the slim record we keep in Atlas. _id is the FPL ID.
type playerDoc struct {
	Entry      int    `bson:"_id"`
	EntryName  string `bson:"entry_name"`
	PlayerName string `bson:"player_name"`
}

var playersColl *mongo.Collection

// connectDB opens the Atlas connection. It returns false if MONGODB_URI is not set.
func connectDB() bool {
	uri := os.Getenv("MONGODB_URI")
	if uri == "" {
		return false
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return false
	}
	playersColl = client.Database("fpl-search").Collection("players")
	return true
}

// saveSnapshot upserts all players into Atlas in batches of 1000.
func saveSnapshot(players []Player) error {
	const batch = 1000
	for i := 0; i < len(players); i += batch {
		end := min(i+batch, len(players))
		models := make([]mongo.WriteModel, 0, end-i)
		for _, p := range players[i:end] {
			doc := playerDoc{Entry: p.Entry, EntryName: p.EntryName, PlayerName: p.PlayerName}
			models = append(models, mongo.NewReplaceOneModel().
				SetFilter(bson.D{{Key: "_id", Value: p.Entry}}).
				SetReplacement(doc).
				SetUpsert(true))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		_, err := playersColl.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// loadSnapshot reads every saved player back from Atlas.
func loadSnapshot() ([]Player, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cur, err := playersColl.Find(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	var docs []playerDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, err
	}

	out := make([]Player, 0, len(docs))
	for _, d := range docs {
		out = append(out, Player{
			Entry:       d.Entry,
			EntryName:   d.EntryName,
			PlayerName:  d.PlayerName,
			entryLower:  strings.ToLower(d.EntryName),
			playerLower: strings.ToLower(d.PlayerName),
		})
	}
	return out, nil
}