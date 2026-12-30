package query

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/modlix-india/analytics-engine/internal/event"
	"github.com/modlix-india/analytics-engine/internal/rollup"
)

// Feature events, sent by the host application itself when a person does something on a page.
//
// The label says what was done, `page.action`, and nothing about who or with what. The second
// and third say how the server took it, for actions that ask the server to change something.
const (
	NameFeature       = "$feature"
	NameFeatureDone   = "$feature_done"
	NameFeatureFailed = "$feature_failed"
)

// Bounds on a request's feature list. It comes from an authorised caller, so these are about
// not doing unbounded work by accident rather than about an attacker.
const (
	maxFeatures       = 2000
	maxFeatureMembers = 20000
	maxOtherActions   = 200
)

// FeatureGroup names one feature and says which actions and pages are it.
//
// The list travels with the question instead of living in the engine: which actions make up
// "Record a payment" is the application's knowledge, it changes with the application, and
// changing it must change what last month says too.
//
// An action ending in `*` stands for every action that starts that way. A named action always
// wins over a star, and a longer star over a shorter one.
type FeatureGroup struct {
	Key     string   `json:"key"`
	Name    string   `json:"name"`
	Area    string   `json:"area"`
	Actions []string `json:"actions"`
	Pages   []string `json:"pages"`
}

// FeatureRow is one feature over the range. Every feature asked about has a row, and a row of
// zeros is the point of asking: it is a feature nobody used.
type FeatureRow struct {
	Key  string `json:"key"`
	Name string `json:"name"`
	Area string `json:"area"`

	// Uses is what people did: actions taken plus pages opened.
	Uses    int64 `json:"uses"`
	Actions int64 `json:"actions"`
	Views   int64 `json:"views"`

	// Done and Failed count only the actions that asked the server to change something, so
	// the two do not add up to Actions.
	Done   int64 `json:"done"`
	Failed int64 `json:"failed"`

	// Visitors is a union over all the feature's actions and pages, not a sum: somebody who
	// used three buttons of one feature is one person.
	Visitors uint64 `json:"visitors"`

	// Sites is how many members of a family used it. One or zero when one site was asked about.
	Sites int `json:"sites"`

	// Accounts is how many companies' signed-in staff used it. Zero on days before the host
	// application began to say which company it was.
	Accounts int `json:"accounts"`

	// PreviousUses is the same count for the preceding period, when a comparison was asked for.
	PreviousUses int64 `json:"previousUses"`
}

// Features answers featureUsage.
type Features struct {
	Rows []FeatureRow `json:"rows"`

	// Other lists the actions no feature claims, so a list that has fallen behind the
	// application says so instead of quietly undercounting.
	Other []Row `json:"other"`

	Used     int   `json:"used"`
	Unused   int   `json:"unused"`
	Uses     int64 `json:"uses"`
	Compared bool  `json:"compared"`
}

// featureIndex finds the feature an action or a page belongs to.
type featureIndex struct {
	exact map[string]int
	stars []featureStar // longest first
	pages map[string][]int
}

type featureStar struct {
	prefix string
	group  int
}

func indexFeatures(groups []FeatureGroup) (*featureIndex, error) {
	if len(groups) > maxFeatures {
		return nil, fmt.Errorf("query: %d features asked about, the limit is %d", len(groups), maxFeatures)
	}
	ix := &featureIndex{exact: map[string]int{}, pages: map[string][]int{}}
	keys := map[string]bool{}
	members := 0
	for g, fg := range groups {
		if fg.Key == "" || keys[fg.Key] {
			return nil, fmt.Errorf("query: feature %d has a key that is empty or used twice: %q", g+1, fg.Key)
		}
		keys[fg.Key] = true
		members += len(fg.Actions) + len(fg.Pages)
		if members > maxFeatureMembers {
			return nil, fmt.Errorf("query: the features name more than %d actions and pages", maxFeatureMembers)
		}
		for _, a := range fg.Actions {
			if p, star := strings.CutSuffix(a, "*"); star {
				if p == "" {
					return nil, fmt.Errorf("query: feature %q claims every action", fg.Key)
				}
				ix.stars = append(ix.stars, featureStar{p, g})
				continue
			}
			// The first feature to name an action keeps it. Counting it in two would make the
			// features add up to more than was done.
			if _, taken := ix.exact[a]; !taken {
				ix.exact[a] = g
			}
		}
		for _, p := range fg.Pages {
			if !slices.Contains(ix.pages[p], g) {
				ix.pages[p] = append(ix.pages[p], g)
			}
		}
	}
	sort.SliceStable(ix.stars, func(i, j int) bool { return len(ix.stars[i].prefix) > len(ix.stars[j].prefix) })
	return ix, nil
}

func (ix *featureIndex) find(action string) (int, bool) {
	if g, ok := ix.exact[action]; ok {
		return g, true
	}
	for _, s := range ix.stars {
		if strings.HasPrefix(action, s.prefix) {
			return s.group, true
		}
	}
	return 0, false
}

// featureUsage counts what people did, by feature.
func (e *Engine) featureUsage(ctx context.Context, req Request, prev *span) (*Result, error) {
	ix, err := indexFeatures(req.Features)
	if err != nil {
		return nil, err
	}

	out := &Features{Rows: make([]FeatureRow, len(req.Features)), Other: []Row{}, Compared: prev != nil}
	for i, g := range req.Features {
		out.Rows[i] = FeatureRow{Key: g.Key, Name: g.Name, Area: g.Area}
	}

	rawHours, err := e.countFeatures(ctx, req, ix, span{req.From, req.To}, out)
	if err != nil {
		return nil, err
	}

	if prev != nil {
		before := &Features{Rows: make([]FeatureRow, len(req.Features))}
		if _, err := e.countFeatures(ctx, req, ix, *prev, before); err != nil {
			return nil, err
		}
		for i := range out.Rows {
			out.Rows[i].PreviousUses = before.Rows[i].Uses
		}
	}

	for _, r := range out.Rows {
		out.Uses += r.Uses
		if r.Uses > 0 {
			out.Used++
		} else {
			out.Unused++
		}
	}
	// Most used first. Equal ones, above all the unused, keep the order they were listed in.
	sort.SliceStable(out.Rows, func(i, j int) bool { return out.Rows[i].Uses > out.Rows[j].Uses })

	return &Result{
		Widget: req.Widget, Site: req.Site, Features: out,
		VisitorsApproximate: true, RawHoursScanned: rawHours,
	}, nil
}

func (e *Engine) countFeatures(ctx context.Context, req Request, ix *featureIndex, s span, out *Features) (int, error) {
	labelDim, pageDim := rollup.DimLabel, rollup.DimPage
	if req.Account != "" {
		labelDim, pageDim = rollup.DimAccountLabel, rollup.DimAccountPage
	}
	labelled, rawHours, err := e.collect(ctx, req.Site, allEvents, labelDim, s)
	if err != nil {
		return 0, err
	}
	labelled = ofAccount(labelled, req.Account)

	sites := make([]map[string]bool, len(out.Rows))
	use := func(g int, site string) {
		if sites[g] == nil {
			sites[g] = map[string]bool{}
		}
		sites[g][site] = true
	}

	// Two merges: one keyed by feature for the people, one of the actions nobody claimed.
	var claimed, other []rollup.Row
	for _, r := range labelled {
		g, known := ix.find(r.Key)
		switch r.Event {
		case NameFeature:
			if !known {
				other = append(other, r)
				continue
			}
			out.Rows[g].Actions += r.Events
			use(g, r.Site)
			r.Key = out.Rows[g].Key
			claimed = append(claimed, r)
		case NameFeatureDone:
			if known {
				out.Rows[g].Done += r.Events
			}
		case NameFeatureFailed:
			if known {
				out.Rows[g].Failed += r.Events
			}
		}
	}

	if len(ix.pages) > 0 {
		views, _, err := e.collect(ctx, req.Site, event.NamePageview, pageDim, s)
		if err != nil {
			return 0, err
		}
		views = ofAccount(views, req.Account)
		for _, r := range views {
			for _, g := range ix.pages[r.Key] {
				out.Rows[g].Views += r.Events
				use(g, r.Site)
				v := r
				v.Key = out.Rows[g].Key
				claimed = append(claimed, v)
			}
		}
	}

	accounts, err := e.featureAccounts(ctx, req, ix, s, len(out.Rows))
	if err != nil {
		return 0, err
	}

	merged, err := rollup.MergeByKey(claimed)
	if err != nil {
		return 0, err
	}
	people := make(map[string]uint64, len(merged))
	for _, m := range merged {
		people[m.Key] = m.Visitors
	}
	for i := range out.Rows {
		r := &out.Rows[i]
		r.Uses = r.Actions + r.Views
		r.Visitors = people[r.Key]
		r.Sites = len(sites[i])
		r.Accounts = accounts[i]
	}

	rest, err := rollup.MergeByKey(other)
	if err != nil {
		return 0, err
	}
	for i, m := range rest {
		if i >= maxOtherActions {
			break
		}
		out.Other = append(out.Other, Row{Label: m.Key, Events: m.Events, Visitors: m.Visitors})
	}
	return rawHours, nil
}

// ofAccount keeps one company's rows and gives them back their plain key. No company means the
// rows were never keyed by one.
func ofAccount(rows []rollup.Row, account string) []rollup.Row {
	if account == "" {
		return rows
	}
	out := rows[:0]
	for _, r := range rows {
		if a, value := rollup.SplitAccountKey(r.Key); a == account {
			r.Key = value
			out = append(out, r)
		}
	}
	return out
}

// featureAccounts counts the companies that used each feature.
func (e *Engine) featureAccounts(ctx context.Context, req Request, ix *featureIndex, s span, n int) ([]int, error) {
	seen := make([]map[string]bool, n)
	use := func(g int, account string) {
		if req.Account != "" && account != req.Account {
			return
		}
		if seen[g] == nil {
			seen[g] = map[string]bool{}
		}
		seen[g][account] = true
	}

	did, _, err := e.collect(ctx, req.Site, NameFeature, rollup.DimAccountLabel, s)
	if err != nil {
		return nil, err
	}
	for _, r := range did {
		account, action := rollup.SplitAccountKey(r.Key)
		if g, ok := ix.find(action); ok {
			use(g, account)
		}
	}
	if len(ix.pages) > 0 {
		opened, _, err := e.collect(ctx, req.Site, event.NamePageview, rollup.DimAccountPage, s)
		if err != nil {
			return nil, err
		}
		for _, r := range opened {
			account, page := rollup.SplitAccountKey(r.Key)
			for _, g := range ix.pages[page] {
				use(g, account)
			}
		}
	}

	out := make([]int, n)
	for i := range seen {
		out[i] = len(seen[i])
	}
	return out, nil
}
