package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/prometheus/prometheus/model/labels"
)

type placementInventoryReport struct {
	MapDigest    string                   `json:"map_digest"`
	MapRevision  uint64                   `json:"map_revision"`
	Namespace    string                   `json:"namespace"`
	Replica      string                   `json:"replica"`
	Store        string                   `json:"store"`
	Tenant       string                   `json:"tenant,omitempty"`
	OutsideScope int                      `json:"outside_namespace"`
	Names        []placementNameInventory `json:"names"`
}

type placementNameInventory struct {
	Name       string `json:"name"`
	Group      string `json:"group"`
	VShard     uint32 `json:"vshard"`
	Epoch      uint64 `json:"write_epoch"`
	Writer     string `json:"writer"`
	WriteOwned bool   `json:"write_owned"`
	Read       bool   `json:"read_authority"`
	CopySource bool   `json:"copy_source_authority"`
}

func inventoryPlacement(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("inventory placement", flag.ContinueOnError)
	var p placementFlags
	p.bind(flags)
	store := flags.String("store", "", "store incarnation being inspected")
	native := flags.String("native-root", "", "offline packed Graphite root")
	promRoot := flags.String("prom-root", "", "offline imported Prometheus root or block")
	tenant := flags.String("tenant", "", "tenant of the imported Prometheus data")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *store == "" || (*native == "") == (*promRoot == "") || (*promRoot == "") != (*tenant == "") {
		return errors.New("inventory placement requires --store and either --native-root or --prom-root with --tenant")
	}
	doc, err := p.open()
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(doc.Stores, func(s v2placement.Store) bool { return s.ID == *store && !s.Blackhole }) {
		return fmt.Errorf("unknown live store incarnation %q", *store)
	}
	resolver, err := v2placement.NewResolver(doc, p.replica)
	if err != nil {
		return err
	}

	var names []string
	if *native != "" {
		names, err = packedPlacementNames(ctx, *native)
	} else {
		prefix := placementTenantPrefix(*tenant)
		if !slices.Contains(doc.Routing.Namespaces, v2placement.Namespace{ID: p.namespace, Prefix: prefix}) {
			return fmt.Errorf("Prometheus placement namespace must have prefix %q", prefix)
		}
		names, err = promPlacementNames(ctx, *promRoot, *tenant)
	}
	if err != nil {
		return err
	}
	slices.Sort(names)
	report := placementInventoryReport{
		MapDigest: resolver.MapDigest(), MapRevision: resolver.MapRevision(),
		Namespace: p.namespace, Replica: p.replica, Store: *store, Tenant: *tenant,
		Names: []placementNameInventory{},
	}
	for _, name := range slices.Compact(names) {
		s, err := resolver.Select(name)
		if err != nil {
			return err
		}
		if s.Namespace != p.namespace {
			report.OutsideScope++
			continue
		}
		r := s.Replica
		report.Names = append(report.Names, placementNameInventory{
			Name: name, Group: s.Group, VShard: s.VShard, Epoch: r.Epoch, Writer: r.Writer,
			WriteOwned: r.Writer == *store, Read: slices.Contains(r.Read, *store),
			CopySource: slices.Contains(r.CopySources, *store),
		})
	}
	return json.NewEncoder(out).Encode(report)
}

func packedPlacementNames(ctx context.Context, root string) (names []string, err error) {
	owner, err := v2core.OpenReadOnly(ctx, root)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	snapshot, err := owner.Snapshot()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	err = snapshot.VisitPolicies(ctx, func(policy v2core.ApplicationPolicy) error {
		names = append(names, policy.Name)
		return nil
	})
	return names, err
}

func promPlacementNames(ctx context.Context, root, tenant string) (names []string, err error) {
	reader, err := prompart.OpenReaderWithOptions(ctx, root, prompart.ReaderOptions{UseImportedIndexes: true})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	names, err = reader.DiscoverLabels(ctx, prom.SelectRequest{
		Tenant: tenant, Start: math.MinInt64, End: math.MaxInt64, Label: labels.MetricName,
	}, prom.QueryLimits{})
	if err != nil {
		return nil, err
	}
	prefix := placementTenantPrefix(tenant)
	for i := range names {
		names[i] = prefix + names[i]
	}
	return names, nil
}

func placementTenantPrefix(tenant string) string {
	return url.PathEscape(tenant) + "/"
}
