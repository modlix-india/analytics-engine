package query

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/modlix-india/analytics-engine/internal/objstore"
	"github.com/modlix-india/analytics-engine/internal/rollup"
	"github.com/modlix-india/analytics-engine/internal/store"
)

// slowStore counts listings and takes the time a bucket does.
type slowStore struct {
	*objstore.Memory
	wait time.Duration
	fail error

	mu    sync.Mutex
	lists map[string]int
}

func (s *slowStore) List(ctx context.Context, prefix string) ([]objstore.Object, error) {
	s.mu.Lock()
	if s.lists == nil {
		s.lists = map[string]int{}
	}
	s.lists[prefix]++
	fail := s.fail
	s.mu.Unlock()
	time.Sleep(s.wait)
	if fail != nil {
		return nil, fail
	}
	return s.Memory.List(ctx, prefix)
}

// quarterHours is an event every quarter of an hour for days, so that every boundary a zone can
// have falls between two of them.
func quarterHours(start time.Time, days int) []store.Row {
	var rows []store.Row
	for i := range days * 24 * 4 {
		rows = append(rows, pv(start.Add(time.Duration(i)*15*time.Minute), "/a", fmt.Sprintf("v%d", i%7)))
	}
	return rows
}

// Reading every file once for a whole series must give each day exactly what collecting that day
// alone gives. New York on 1 November has a day of 25 hours.
func TestASeriesIsEveryDayOnItsOwn(t *testing.T) {
	start := utc(2026, 10, 29, 0, 0)
	dir := fixture(t, quarterHours(start, 7))
	e := New(dir)
	for _, zone := range []string{"UTC", "Asia/Kolkata", "Asia/Kathmandu", "America/New_York"} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		// Neither end is a whole hour, nor a whole day.
		all := span{start.Add(5*time.Hour + 20*time.Minute), start.Add(6*24*time.Hour + 9*time.Hour + 40*time.Minute)}
		days := daySpans(all, loc)
		got, rawHours, err := e.collectSpans(context.Background(), "s.example", "$pageview", rollup.DimNone, days)
		if err != nil {
			t.Fatal(err)
		}
		wantRaw := 0
		for i, d := range days {
			one, n, err := e.collect(context.Background(), "s.example", "$pageview", rollup.DimNone, d)
			if err != nil {
				t.Fatal(err)
			}
			wantRaw += n
			a, _ := rollup.MergeByKey(got[i])
			b, _ := rollup.MergeByKey(one)
			if !reflect.DeepEqual(a, b) {
				t.Errorf("%s, day %d: %+v in the series, %+v alone", zone, i, a, b)
			}
			// And both are the truth: one event every quarter of an hour.
			if want := int64(d.End.Sub(d.Start) / (15 * time.Minute)); len(a) != 1 || a[0].Events < want || a[0].Events > want+1 {
				t.Errorf("%s, day %d: %+v, want about %d events", zone, i, a, want)
			}
		}
		if rawHours != wantRaw {
			t.Errorf("%s: %d raw hours, want %d", zone, rawHours, wantRaw)
		}
	}
}

func TestADashboardListsAPartitionOnce(t *testing.T) {
	start := utc(2026, 9, 10, 0, 0)
	dir := fixture(t, quarterHours(start, 5))
	mem := objstore.NewMemory()
	uploadAndWipe(t, dir, mem)
	st := &slowStore{Memory: mem, wait: 5 * time.Millisecond}
	e := New(dir)
	e.Remote = st

	var wg sync.WaitGroup
	for _, w := range []string{WidgetPageviewsOverTime, WidgetTopPages, WidgetTopEvents, WidgetEventTimeline, WidgetEntryPages} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := e.Query(context.Background(), Request{
				Widget: w, Site: "s.example", Timezone: "Asia/Kolkata", From: start, To: start.Add(5 * 24 * time.Hour),
			})
			if err != nil || len(res.Rows) == 0 {
				t.Errorf("%s: %v %+v", w, err, res)
			}
		}()
	}
	wg.Wait()
	for prefix, n := range st.lists {
		if n != 1 {
			t.Errorf("%s was listed %d times", prefix, n)
		}
	}
}

// A bucket that could not be reached for a moment must not leave the day empty afterwards.
func TestAFailedListingIsNotRemembered(t *testing.T) {
	start := utc(2026, 9, 10, 0, 0)
	dir := fixture(t, quarterHours(start, 1))
	mem := objstore.NewMemory()
	uploadAndWipe(t, dir, mem)
	st := &slowStore{Memory: mem, fail: errors.New("unreachable")}
	e := New(dir)
	e.Remote = st
	ask := func() int64 {
		res, err := e.Query(context.Background(), Request{Widget: WidgetTopPages, Site: "s.example", From: start, To: start.Add(24 * time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		return res.Total.Events
	}
	if n := ask(); n != 0 {
		t.Fatalf("%d events from a bucket that is not there", n)
	}
	st.mu.Lock()
	st.fail = nil
	st.mu.Unlock()
	if n := ask(); n != 96 {
		t.Errorf("%d events once the bucket is back, want 96", n)
	}
}
