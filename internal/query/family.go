package query

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/modlix-india/analytics-engine/internal/objstore"
	"github.com/modlix-india/analytics-engine/internal/store"
)

// A family is every site whose key starts the same way, asked about as one: `cxzump_*`.
//
// Events are always filed under the site they happened on. That is what keeps one tenant's
// numbers out of another's, and it does not change here. What an application's OWNER needs is
// the opposite view, the same application across all its tenants, and that is a way of reading,
// not a second copy: nothing is written twice, one tenant can still be picked out of the
// answer, and history collected before anyone asked is included.
//
// The engine does not decide who may ask. A family is a site like any other to the Authorizer,
// and the embedder computes it (the ui service does, for the owner of an app that is set to
// collect at the owner).

// memberTTL is how long the list of a family's sites is kept. A tenant that sends its first
// event ever is missing from the owner's view for at most this long.
const memberTTL = time.Minute

// listParallel bounds how many partitions are listed at once. Listing is a round trip to the
// bucket each, and a family has one partition per member per day.
const listParallel = 16

type family struct{ prefix, suffix string }

// familyOf reads a family out of a site, or reports that the site is an ordinary one.
//
// The suffix is what is left after the star. It is how a sibling partition keeps its meaning:
// the crawler visits of `app_*` are `app_*.crawl`, the crawl partitions of the same members.
func familyOf(site string) (family, bool) {
	prefix, suffix, found := strings.Cut(site, "*")
	if !found {
		return family{}, false
	}
	return family{prefix, suffix}, true
}

// checkSite refuses a star anywhere but where a family has one, so a malformed key can never
// widen into more sites than were meant.
func checkSite(site string) error {
	f, ok := familyOf(site)
	if !ok {
		return nil
	}
	if len(f.prefix) < 2 || !strings.HasSuffix(f.prefix, "_") || strings.Contains(f.suffix, "*") {
		return fmt.Errorf("query: %q is not a site", site)
	}
	return nil
}

// has reports whether a partition directory belongs to the family.
//
// A dot marks a sibling partition (see ingest.CrawlSiteSuffix), so a member without the
// family's own suffix is only counted when it has no dot at all. Without that, asking for the
// visitors of `app_*` would add every crawler to them.
func (f family) has(dir string) bool {
	rest, ok := strings.CutPrefix(dir, store.SafeSegment(f.prefix))
	if !ok {
		return false
	}
	if f.suffix != "" {
		rest, ok = strings.CutSuffix(rest, store.SafeSegment(f.suffix))
		if !ok {
			return false
		}
	}
	return rest != "" && !strings.Contains(rest, ".")
}

// memberName is the part of a site that tells members apart: the client code, for Modlix.
func (f family) memberName(site string) string {
	return strings.TrimSuffix(strings.TrimPrefix(site, f.prefix), f.suffix)
}

type memberList struct {
	dirs    []string
	expires time.Time
}

type memberCache struct {
	mu   sync.Mutex
	list map[string]memberList
}

// members lists the partition directories of a family, on local disk and in the bucket.
func (e *Engine) members(ctx context.Context, tier string, f family) ([]string, error) {
	key := tier + "\x00" + f.prefix + "\x00" + f.suffix

	e.memberCache.mu.Lock()
	hit, ok := e.memberCache.list[key]
	e.memberCache.mu.Unlock()
	if ok && time.Now().Before(hit.expires) {
		return hit.dirs, nil
	}

	seen := map[string]bool{}
	entries, err := os.ReadDir(filepath.Join(e.DataDir, tier))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	for _, en := range entries {
		if en.IsDir() && f.has(en.Name()) {
			seen[en.Name()] = true
		}
	}

	complete := true
	if e.Remote != nil {
		dirs, err := objstore.Dirs(ctx, e.Remote, tier+"/"+store.SafeSegment(f.prefix))
		if err != nil {
			// The same choice filesIn makes: what is local, with a warning, beats nothing.
			// Not remembered, or a blip would hide members for a minute after it ended.
			complete = false
			if e.Log != nil {
				e.Log.Warn("query: listing the sites of a family failed; answering from local data only",
					"family", f.prefix+"*"+f.suffix, "err", err)
			}
		}
		for _, d := range dirs {
			if name := strings.TrimPrefix(d, tier+"/"); f.has(name) {
				seen[name] = true
			}
		}
	}

	out := make([]string, 0, len(seen))
	for d := range seen {
		out = append(out, d)
	}
	sort.Strings(out)

	if complete {
		e.memberCache.mu.Lock()
		if e.memberCache.list == nil {
			e.memberCache.list = map[string]memberList{}
		}
		e.memberCache.list[key] = memberList{dirs: out, expires: time.Now().Add(memberTTL)}
		e.memberCache.mu.Unlock()
	}
	return out, nil
}

// familyFiles is filesIn for a family: the same day of every member.
func (e *Engine) familyFiles(ctx context.Context, tier string, f family, date string) ([]string, error) {
	members, err := e.members(ctx, tier, f)
	if err != nil {
		return nil, err
	}

	found := make([][]string, len(members))
	errs := make([]error, len(members))
	slots := make(chan struct{}, listParallel)
	var wg sync.WaitGroup
	for i, m := range members {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			found[i], errs[i] = e.partitionFiles(ctx, tier, m, date)
		}()
	}
	wg.Wait()

	var out []string
	for i := range members {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out = append(out, found[i]...)
	}
	return out, nil
}

// memberBreakdown ranks the members of a family by one event, page views unless told otherwise.
//
// Read from the total rows, so the visitor and visit counts are the headline ones.
func (e *Engine) memberBreakdown(ctx context.Context, req Request) (*Result, error) {
	f, ok := familyOf(req.Site)
	if !ok {
		return nil, fmt.Errorf("query: %s needs a family of sites, and %q is one site", req.Widget, req.Site)
	}
	rows, rawHours, err := e.collect(ctx, req.Site, req.Event, dimTotal, span{req.From, req.To})
	if err != nil {
		return nil, err
	}
	for i := range rows {
		rows[i].Key = f.memberName(rows[i].Site)
	}
	return ranked(req, rows, rawHours)
}
