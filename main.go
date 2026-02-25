package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// ============================================================
// 1. Promise.all → errgroup
//    Run all concurrently. If ANY fails, cancel the rest.
//    JS: const [a, b, c] = await Promise.all([fetchA(), fetchB(), fetchC()])
// ============================================================

func promiseAll() {
	fmt.Println("=== Promise.all (errgroup) ===")

	type Result struct {
		user   string
		orders string
		cart   string
	}
	var res Result

	g, ctx := errgroup.WithContext(context.Background())

	g.Go(func() error {
		// Simulate fetching user
		select {
		case <-time.After(1 * time.Second):
			res.user = "UserA"
			return nil
		case <-ctx.Done():
			return ctx.Err() // Cancelled if another fails
		}
	})

	g.Go(func() error {
		// Simulate failure
		select {
		case <-time.After(500 * time.Millisecond):
			return fmt.Errorf("orders service down")
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	g.Go(func() error {
		select {
		case <-time.After(2 * time.Second):
			res.cart = "ItemA"
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	if err := g.Wait(); err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	fmt.Printf("  Results: %+v\n", res)
}

// ============================================================
// 2. Promise.allSettled → sync.WaitGroup
//    Run all concurrently. Wait for ALL to finish.
//    Never short-circuit. Collect successes and failures.
//    JS: const results = await Promise.allSettled([p1, p2, p3])
// ============================================================

func promiseAllSettled() {
	fmt.Println("\n=== Promise.allSettled (WaitGroup) ===")

	type Result struct {
		task     string
		err      error
		response string
	}
	var res []Result

	var g sync.WaitGroup

	g.Go(func() {
		// Simulate fetching user
		time.Sleep(1 * time.Second)
		res = append(res, Result{task: "user", err: nil, response: "UserA"})
	})

	g.Go(func() {
		// Simulate failure
		time.Sleep(500 * time.Millisecond)
		res = append(res, Result{task: "orders", err: fmt.Errorf("orders service down"), response: ""})
	})

	g.Go(func() {
		time.Sleep(2 * time.Second)
		res = append(res, Result{task: "cart ", err: nil, response: "ItemA"})
	})

	g.Wait()

	for _, r := range res {
		fmt.Printf("Task: %s,", r.task)
		if r.err != nil {
			fmt.Printf(" error: %s\n", r.err.Error())
		} else {
			fmt.Printf(" response: %s\n", r.response)
		}
	}
}

// ============================================================
// 3. Promise.race → first result, win or lose
//    Return the first to finish, whether it succeeded or failed.
//    JS: const result = await Promise.race([p1, p2, p3])
// ============================================================

func promiseRace() {
	fmt.Println("\n=== Promise.race (first to finish, success or failure) ===")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type Result struct {
		task     string
		err      error
		response string
	}

	ch := make(chan Result, 3)

	go func() {
		// Simulate fetching user
		select {
		case <-time.After(1 * time.Second):
			ch <- Result{task: "user", err: nil, response: "UserA"}
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		// Simulate failure
		select {
		case <-time.After(500 * time.Millisecond):
			ch <- Result{task: "orders", err: fmt.Errorf("orders service down"), response: ""}
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		select {
		case <-time.After(2 * time.Second):
			ch <- Result{task: "cart", err: nil, response: "ItemA"}
		case <-ctx.Done():
			return
		}
	}()

	first := <-ch // consume the 1st response
	cancel()      // cancel other requests

	fmt.Printf("First Response: %s,", first.task)
	if first.err != nil {
		fmt.Printf(" error: %s\n", first.err.Error())
	} else {
		fmt.Printf(" response: %s\n", first.response)
	}
}

// ============================================================
// 4. Promise.any → first SUCCESS, ignore failures
//    Skip failures, return first success. Only fail if ALL fail.
//    JS: const result = await Promise.any([p1, p2, p3])
// ============================================================

func promiseAny() {
	fmt.Println("\n=== Promise.any (first success) ===")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type Result struct {
		task     string
		err      error
		response string
	}

	ch := make(chan Result, 3)

	go func() {
		// Simulate fetching user
		select {
		case <-time.After(1 * time.Second):
			ch <- Result{task: "user", err: nil, response: "UserA"}
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		// Simulate failure
		select {
		case <-time.After(500 * time.Millisecond):
			ch <- Result{task: "orders", err: fmt.Errorf("orders service down"), response: ""}
		case <-ctx.Done():
			return
		}
	}()

	go func() {
		select {
		case <-time.After(2 * time.Second):
			ch <- Result{task: "cart", err: nil, response: "ItemA"}
		case <-ctx.Done():
			return
		}
	}()

	for range 3 {
		res := <-ch
		if res.err == nil { // first success
			cancel()
			fmt.Printf("First success: %+v\n", res)
			return
		}
	}
	fmt.Println("All Failed")
}

// ============================================================
// 5. .then() chaining → function composition with channels
//    JS: fetch(url).then(parse).then(validate).then(save)
// ============================================================

type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

// JS version:
//
// fetch(url)
//   .then(res => res.json())
//   .then(data => validate(data))
//   .then(valid => save(valid))
//   .catch(err => handleError(err))

// Go version: just write it top to bottom.
// Every line here is async under the hood (the goroutine yields
// during I/O), but reads like synchronous code.

func promiseThen() {
	fmt.Println("\n=== .then() chaining ===")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	url := "https://jsonplaceholder.typicode.com/users/1"
	// client := http.Client{Timeout: 5 * time.Second}
	// res, err := client.Get(url)

	res, err := fetch(ctx, url)
	if err != nil {
		fmt.Printf("fetch error: %s\n", err.Error())
		return
	}
	defer res.Body.Close()

	var user User
	if err := json.NewDecoder(res.Body).Decode(&user); err != nil {
		fmt.Printf("json error: %s", err.Error())
		return
	}

	if err := validate(user); err != nil {
		fmt.Printf("validate error: %s", err.Error())
		return
	}

	if err := save(ctx, user); err != nil {
		fmt.Printf("save error:  %s", err.Error())
		return
	}
}

func fetch(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("building request: %w\n", err)
	}

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch: %w", err)
	}

	return res, err
}

func validate(u User) error {
	if u.Name == "" {
		return fmt.Errorf("name is required")
	}
	if u.Email == "" {
		return fmt.Errorf("email is required")
	}
	return nil
}

func save(ctx context.Context, u User) error {
	// pretend database insert
	fmt.Printf("Saved user: %+v\n", u)
	return nil
}

func main() {
	promiseAll()
	promiseAllSettled()
	promiseRace()
	promiseAny()
	promiseThen()
}
