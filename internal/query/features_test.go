package query

import (
	"context"
	"testing"
	"time"

	"github.com/modlix-india/analytics-engine/internal/store"
)

func featureRows() []store.Row {
	d, v := "cxzump_DISHA1", "cxzump_VALMA"
	at := func(min int) time.Time { return famBase.Add(time.Duration(min) * time.Minute) }
	page := pv(at(9), "/x/page/updates", "a")
	page.Page = "updates"
	return []store.Row{
		on(d, act(at(0), NameFeature, "caseView.txReceiptSave", "a")),
		on(d, act(at(1), NameFeatureDone, "caseView.txReceiptSave", "a")),
		on(d, act(at(2), NameFeature, "caseView.txReceiptOpen", "a")),
		on(v, act(at(3), NameFeature, "caseView.txReceiptSave", "c")),
		on(v, act(at(4), NameFeatureFailed, "caseView.txReceiptSave", "c")),
		on(d, act(at(5), NameFeature, "caseView.closePopup", "b")),
		on(d, act(at(6), NameFeature, "caseView.brandNew", "b")),
		// A labelled click of the old kind is not a feature event.
		on(d, act(at(7), "click", "caseView.txReceiptSave", "b")),
		on(d, page),
		// The period before.
		on(d, act(at(-60*24*3), NameFeature, "caseView.txReceiptSave", "z")),
	}
}

var featureList = []FeatureGroup{
	{Key: "receipt", Name: "Record a payment", Area: "Money", Actions: []string{"caseView.txReceipt*"}},
	{Key: "updates", Name: "Updates", Area: "Customers", Pages: []string{"updates"}},
	{Key: "never", Name: "Special note", Area: "Documents", Actions: []string{"caseView.note"}},
	{Key: "hide", Name: "Popups closed", Area: "", Actions: []string{"caseView.closePopup"}},
}

func TestFeatureUsage(t *testing.T) {
	e := New(sitesFixture(t, featureRows()))
	res := familyQuery(t, e, Request{Widget: WidgetFeatureUsage, Site: "cxzump_*", Features: featureList, Compare: ComparePrevious})
	got := map[string]FeatureRow{}
	for _, r := range res.Features.Rows {
		got[r.Key] = r
	}

	want := FeatureRow{Key: "receipt", Name: "Record a payment", Area: "Money",
		Uses: 3, Actions: 3, Done: 1, Failed: 1, Visitors: 2, Sites: 2, PreviousUses: 1}
	if got["receipt"] != want {
		t.Errorf("receipt = %+v\nwant      %+v", got["receipt"], want)
	}
	if r := got["updates"]; r.Uses != 1 || r.Views != 1 || r.Visitors != 1 || r.Sites != 1 {
		t.Errorf("a feature that is a page = %+v", r)
	}
	// Unused is an answer, not an absence.
	if r, ok := got["never"]; !ok || r.Uses != 0 || r.Name != "Special note" {
		t.Errorf("unused feature = %+v, listed %v", r, ok)
	}
	if f := res.Features; f.Used != 3 || f.Unused != 1 || f.Uses != 5 || !f.Compared {
		t.Errorf("totals = %+v", f)
	}
	if o := res.Features.Other; len(o) != 1 || o[0].Label != "caseView.brandNew" {
		t.Errorf("actions nobody claimed = %+v", o)
	}

	one := familyQuery(t, e, Request{Widget: WidgetFeatureUsage, Site: "cxzump_VALMA", Features: featureList})
	if r := one.Features.Rows[0]; r.Key != "receipt" || r.Uses != 1 || r.Sites != 1 || one.Features.Compared {
		t.Errorf("one client = %+v", r)
	}
}

func TestANamedActionBeatsAStarAndALongStarAShortOne(t *testing.T) {
	ix, err := indexFeatures([]FeatureGroup{
		{Key: "page", Actions: []string{"caseView.*"}},
		{Key: "receipt", Actions: []string{"caseView.txReceipt*"}},
		{Key: "send", Actions: []string{"caseView.txReceiptSend"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for action, want := range map[string]int{"caseView.other": 0, "caseView.txReceiptSave": 1, "caseView.txReceiptSend": 2} {
		if g, ok := ix.find(action); !ok || g != want {
			t.Errorf("%s belongs to %d (found %v), want %d", action, g, ok, want)
		}
	}
	if _, ok := ix.find("deals.save"); ok {
		t.Error("an action of another page was claimed")
	}
}

func TestABadFeatureListIsRefused(t *testing.T) {
	e := New(t.TempDir())
	for name, fs := range map[string][]FeatureGroup{
		"no key":     {{Name: "x"}},
		"same key":   {{Key: "a"}, {Key: "a"}},
		"everything": {{Key: "a", Actions: []string{"*"}}},
		"too many":   make([]FeatureGroup, maxFeatures+1),
	} {
		_, err := e.Query(context.Background(), Request{Widget: WidgetFeatureUsage, Site: "cxzump_*",
			From: famBase, To: famBase.Add(time.Hour), Features: fs})
		if err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// One address, many companies: LeadZump. The site cannot tell them apart, the company code can.
func TestFeaturesOfOneCompany(t *testing.T) {
	site := "leadzumptwo_SYSTEM"
	by := func(account string, r store.Row) store.Row { r.Account = account; return on(site, r) }
	at := func(min int) time.Time { return famBase.Add(time.Duration(min) * time.Minute) }
	view := func(min int, visitor string) store.Row {
		r := pv(at(min), "/x/page/updates", visitor)
		r.Page = "updates"
		return r
	}
	e := New(sitesFixture(t, []store.Row{
		by("ACME", act(at(0), NameFeature, "caseView.txReceiptSave", "a")),
		by("ACME", act(at(1), NameFeatureDone, "caseView.txReceiptSave", "a")),
		by("ACME", act(at(2), NameFeature, "caseView.brandNew", "a")),
		by("ACME1", act(at(3), NameFeature, "caseView.txReceiptSave", "b")),
		by("ACME1", view(4, "b")),
		by("", act(at(5), NameFeature, "caseView.txReceiptSave", "c")),
		by("", view(6, "c")),
	}))
	rows := func(account string) map[string]FeatureRow {
		res := familyQuery(t, e, Request{Widget: WidgetFeatureUsage, Site: site, Features: featureList, Account: account})
		out := map[string]FeatureRow{}
		for _, r := range res.Features.Rows {
			out[r.Key] = r
		}
		return out
	}

	all := rows("")
	if r := all["receipt"]; r.Uses != 3 || r.Accounts != 2 || r.Visitors != 3 {
		t.Errorf("everybody = %+v, want 3 uses by 2 companies", r)
	}
	if r := all["updates"]; r.Uses != 2 || r.Accounts != 1 {
		t.Errorf("a page, everybody = %+v, want 2 uses, 1 company", r)
	}
	// ACME1 starts with ACME and is another company.
	acme := rows("ACME")
	if r := acme["receipt"]; r.Uses != 1 || r.Done != 1 || r.Accounts != 1 || r.Visitors != 1 {
		t.Errorf("ACME = %+v", r)
	}
	if r := acme["updates"]; r.Uses != 0 || r.Accounts != 0 {
		t.Errorf("ACME never opened the page: %+v", r)
	}
	if r := rows("ACME1")["updates"]; r.Uses != 1 || r.Views != 1 {
		t.Errorf("ACME1 = %+v", r)
	}

	res := familyQuery(t, e, Request{Widget: WidgetBreakdownByProperty, Site: site, Property: "account"})
	if len(res.Rows) != 1 || res.Rows[0].Label != "ACME1" {
		t.Errorf("companies by page views = %+v", res.Rows)
	}
}
