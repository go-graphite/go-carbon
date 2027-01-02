package tags

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/go-graphite/go-carbon/helper/qa"
)

func TestQueue(t *testing.T) {
	qa.Root(t, func(dir string) {
		assert := assert.New(t)

		buf := make(chan string, 100)

		q, err := NewQueue(dir, func(series []string) error {
			for i := 0; i < len(series); i++ {
				buf <- series[i]
			}
			return nil
		}, 1)
		assert.NoError(err)
		assert.NotNil(q)

		defer q.Stop()

		q.Add("hello.world;key=value")
		q.Add("hello.world;key=value2")

		assert.Equal("hello.world;key=value", <-buf)
		assert.Equal("hello.world;key=value2", <-buf)
	})
}

func TestQueueLag(t *testing.T) {
	qa.Root(t, func(dir string) {
		assert := assert.New(t)

		exit := make(chan bool)

		q, err := NewQueue(dir, func(series []string) error {
			<-exit
			return nil
		}, 1)
		assert.NoError(err)
		assert.NotNil(q)

		defer q.Stop()

		q.Add("hello.world;key=value")

		assert.True(q.Lag() < time.Second)
		close(exit)
	})
}

// spec: With a tag update interval of 2, 2 ordinary tag updates queue only 1 refresh and an immediate update still queues its own refresh.
func TestPerfAddRespectsUpdateInterval(t *testing.T) {
	db, err := leveldb.Open(storage.NewMemStorage(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	tags := &Tags{q: &Queue{db: db}, options: &Options{TagDBUpdateInterval: 2}}
	tags.Add("skipped;key=value", false)
	tags.Add("sampled;key=value", false)
	tags.Add("immediate;key=value", true)

	got := make(map[string]bool)
	iter := db.NewIterator(nil, nil)
	defer iter.Release()
	for iter.Next() {
		got[string(iter.Key()[8:])] = true
	}
	if err := iter.Error(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !got["sampled;key=value"] || !got["immediate;key=value"] {
		t.Fatalf("queued series = %v", got)
	}
}
