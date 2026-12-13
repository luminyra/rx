package rx_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/rx"
)

func Example() {
	type stock struct {
		sku   string
		units int
	}
	updates := rx.Just(stock{"SKU-101", 0}, stock{"SKU-102", 7}, stock{"SKU-103", 0})
	skus, err := updates.Filter(func(s stock) bool { return s.units == 0 }).
		Map(func(s stock) string { return s.sku }).
		Take(2).Collect(context.Background())
	fmt.Println(skus, err)
	// Output: [SKU-101 SKU-103] <nil>
}

func ExampleObservable_All() {
	events := rx.Just("created", "paid", "shipped")
	for status, err := range events.All(context.Background()) {
		if err != nil {
			fmt.Println(err)
			break
		}
		fmt.Println("order 42:", status)
		if status == "paid" {
			break
		}
	}
	// Output:
	// order 42: created
	// order 42: paid
}

func ExampleObservable_accumulation() {
	type payment struct{ orderID, cents int }
	payments := rx.Just(payment{41, 1200}, payment{42, 300}, payment{43, 4500})
	add := func(total int, p payment) int { return total + p.cents }
	ctx := context.Background()
	running, err := payments.Scan(0, add).Collect(ctx)
	fmt.Println(running, err)
	final, err := payments.Reduce(0, add).Collect(ctx)
	fmt.Println(final, err)
	// Output:
	// [1200 1500 6000] <nil>
	// [6000] <nil>
}

func ExampleFromChannel() {
	events := make(chan string, 3)
	for _, status := range []string{"created", "paid", "shipped"} {
		events <- status
	}
	close(events)
	updates, err := rx.FromChannel(events).
		Map(func(status string) string { return "order 42: " + status }).
		Collect(context.Background())
	for _, update := range updates {
		fmt.Println(update)
	}
	fmt.Println(err)
	// Output:
	// order 42: created
	// order 42: paid
	// order 42: shipped
	// <nil>
}

func ExampleBuffer() {
	orders := rx.Just(41, 42, 43)
	batches, err := rx.Buffer(orders, 2, time.Minute).Collect(context.Background())
	fmt.Println(batches, err)
	// Output: [[41 42] [43]] <nil>
}

func ExampleInterval() {
	for tick, err := range rx.Interval(time.Millisecond).All(context.Background()) {
		if err != nil {
			fmt.Println(err)
			break
		}
		fmt.Println("inventory scan", tick+1)
		if tick == 2 {
			break // stop the timer after the third scan
		}
	}
	// Output:
	// inventory scan 1
	// inventory scan 2
	// inventory scan 3
}

func ExampleMerge() {
	// The sources run at once, so values from different sources interleave
	// in arrival order.
	updates, err := rx.Merge(
		rx.Just("order created", "order paid"),
		rx.Just("stock reserved"),
	).Collect(context.Background())
	slices.Sort(updates)
	fmt.Println(updates, err)

	// The first failure ends the merged stream.
	_, err = rx.Merge(
		rx.Just("order created"),
		rx.Fail[string](errors.New("shipment feed unavailable")),
	).Collect(context.Background())
	fmt.Println(err)
	// Output:
	// [order created order paid stock reserved] <nil>
	// shipment feed unavailable
}

func ExampleObservable_MapAsyncOrdered() {
	stock := map[int]int{1: 12, 2: 0, 3: 5}
	lookup := func(_ context.Context, id int) (int, error) {
		time.Sleep(time.Duration(4-id) * time.Millisecond) // simulate different inventory response times
		return stock[id], nil
	}
	inventory, err := rx.Just(1, 2, 3).MapAsyncOrdered(3, lookup).Collect(context.Background())
	fmt.Println(inventory, err)
	// Output: [12 0 5] <nil>
}

func ExampleGo() {
	orders := rx.New(func(ctx context.Context, e rx.Emitter[int]) func() {
		rx.Go(ctx, func() {
			e.Next(42)
			e.Complete()
		})
		return nil
	})
	updates := orders.Map(func(id int) string {
		panic(fmt.Sprintf("cannot format order %d", id))
	})
	defer func() {
		p := recover().(conc.Panic)
		fmt.Println("recovered:", p.Value)
	}()
	_, _ = updates.Collect(context.Background())
	// Output: recovered: cannot format order 42
}

func ExampleNew() {
	events := rx.New(func(ctx context.Context, e rx.Emitter[string]) func() {
		for _, status := range []string{"created", "paid", "shipped"} {
			if ctx.Err() != nil {
				return nil
			}
			e.Next(status)
		}
		e.Complete()
		return nil
	})

	sub := events.Subscribe(context.Background(), rx.Observer[string]{
		Next:     func(status string) { fmt.Println("order 42:", status) },
		Complete: func() { fmt.Println("order stream complete") },
	})
	<-sub.Done()
	// Output:
	// order 42: created
	// order 42: paid
	// order 42: shipped
	// order stream complete
}
