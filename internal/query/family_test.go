package query

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modlix-india/analytics-engine/internal/objstore"
	"github.com/modlix-india/analytics-engine/internal/rollup"
	"github.com/modlix-india/analytics-engine/internal/store"
)

// sitesFixture is fixture for rows of several sites.
func sitesFixture(t testing.TB, rows []store.Row) string {
	t.Helper()
	dir := t.TempDir()
	parts := map[string][]store.Row{}
	for _, r := range rows {
		site, date := store.PartitionOf(&r)
		k := store.SafeSegment(site) + "/" + date
		parts[k] = append(parts[k], r)
	}
	for k, rs := range parts {
		if err := store.WriteFile(filepath.Join(dir, "data", k, "n1-000000000001.parquet"), rs); err != nil {
			t.Fatal(err)
		}
		if err := rollup.WriteFile(filepath.Join(dir, "rollup", k, "n1-000000000001.parquet"), rollup.Build(rs)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func on(site string, r store.Row) store.Row { r.Site = site; return r }

func act(at time.Time, name, label, visitor string) store.Row {
	return store.Row{TSServer: at.UnixMilli(), Name: name, Label: label, Visitor: visitor, Session: "s-" + visitor}
}

var famBase = utc(2026, 12, 20, 10, 5)

func familyRows() []store.Row {
	return []store.Row{
		on("cxzump_DISHA1", pv(famBase, "/cases", "a")),
		on("cxzump_DISHA1", pv(famBase.Add(time.Minute), "/cases", "b")),
		on("cxzump_VALMA", pv(famBase.Add(2*time.Minute), "/cases", "c")),
		on("cxzump_VALMA", pv(famBase.Add(26*time.Hour), "/money", "c2")),
		// None of these is a CXZump client.
		on("cxzumptwo_FIN", pv(famBase, "/cases", "x")),
		on("cx_FIN", pv(famBase, "/cases", "y")),
		on("cxzump_DISHA1.crawl", pv(famBase, "/cases", "bot")),
	}
}

func familyQuery(t *testing.T, e *Engine, req Request) *Result {
	t.Helper()
	if req.From.IsZero() {
		req.From, req.To = famBase.Add(-6*time.Minute), famBase.Add(72*time.Hour)
	}
	res, err := e.Query(context.Background(), req)
	if err != nil {
		t.Fatalf("%s on %s: %v", req.Widget, req.Site, err)
	}
	return res
}

func labels(rows []Row) string {
	var out []string
	for _, r := range rows {
		out = append(out, fmt.Sprintf("%s=%d/%d", r.Label, r.Events, r.Visitors))
	}
	return strings.Join(out, " ")
}

func TestFamilyReadsEveryMemberAndNobodyElse(t *testing.T) {
	e := New(sitesFixture(t, familyRows()))

	// From rollups, from raw rows, and per visit: the three ways a widget reads.
	if got := labels(familyQuery(t, e, Request{Widget: WidgetTopPages, Site: "cxzump_*"}).Rows); got != "/cases=3/3 /money=1/1" {
		t.Errorf("topPages over the family = %q", got)
	}
	if got := labels(familyQuery(t, e, Request{Widget: WidgetEntryPages, Site: "cxzump_*"}).Rows); !strings.Contains(got, "/cases=3") {
		t.Errorf("entryPages over the family = %q", got)
	}
	if got := labels(familyQuery(t, e, Request{Widget: WidgetMemberBreakdown, Site: "cxzump_*"}).Rows); got != "DISHA1=2/2 VALMA=2/2" {
		t.Errorf("memberBreakdown = %q", got)
	}
	// One member is still exactly itself.
	if got := labels(familyQuery(t, e, Request{Widget: WidgetTopPages, Site: "cxzump_DISHA1"}).Rows); got != "/cases=2/2" {
		t.Errorf("one member = %q", got)
	}
}

func TestFamilyFromTheBucket(t *testing.T) {
	dir := sitesFixture(t, familyRows())
	mem := objstore.NewMemory()
	uploadAndWipe(t, dir, mem)
	e := New(dir)
	e.Remote = mem
	if got := labels(familyQuery(t, e, Request{Widget: WidgetMemberBreakdown, Site: "cxzump_*"}).Rows); got != "DISHA1=2/2 VALMA=2/2" {
		t.Errorf("memberBreakdown from the bucket = %q", got)
	}
}

func TestFamilyKeepsCrawlersApart(t *testing.T) {
	f, _ := familyOf("cxzump_*.crawl")
	for dir, want := range map[string]bool{
		"cxzump_disha1.crawl": true, "cxzump_disha1": false, "cxzump_.crawl": false, "cxzumptwo_fin.crawl": false,
	} {
		if f.has(dir) != want {
			t.Errorf("crawl family has %q = %v", dir, !want)
		}
	}
}

func TestAStarOnlyWhereAFamilyHasOne(t *testing.T) {
	for _, site := range []string{"*", "_*", "cx*", "cxzump_*_*", "cxzump*"} {
		if err := checkSite(site); err == nil {
			t.Errorf("%q was accepted", site)
		}
	}
	for _, site := range []string{"cxzump_*", "cxzump_*.crawl", "cxzump_FIN", "shop.example"} {
		if err := checkSite(site); err != nil {
			t.Errorf("%q was refused: %v", site, err)
		}
	}
	e := New(t.TempDir())
	if _, err := e.Query(context.Background(), Request{Widget: WidgetMemberBreakdown, Site: "cxzump_FIN",
		From: famBase, To: famBase.Add(time.Hour)}); err == nil {
		t.Error("memberBreakdown answered for one site")
	}
}
