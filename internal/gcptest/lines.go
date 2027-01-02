package gcptest

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"
)

// Line is one line of the export as read.sql gives it, without row_key; a column
// that is not in it is null.
type Line map[string]string

// Loaded is the line loaded at a time other than its export_time, as microseconds
// in a column that no statement asks for.
func (l Line) Loaded(at time.Time) Line { return l.With(Line{loadedColumn: micros(at)}) }

const loadedColumn = "loaded_us"

// ReadColumns are the columns of read.sql, without row_key.
var ReadColumns = strings.Fields(`billing_account_id usage_day invoice_month publisher_type cost_type usage_start_us usage_end_us export_us
	service_id service_description sku_id sku_description project_id project_name project project_labels labels system_labels tags
	location region zone resource_global_name resource_name currency conversion_rate cost cost_at_list cost_at_effective_price_default credits
	usage_amount usage_unit pricing_amount pricing_unit list_price effective_price_default pricing_unit_quantity tier_start_amount
	adjustment_type adjustment_mode adjustment_id adjustment_description transaction_type seller_name consumption_model_id
	consumption_model_description applied_subscription_instance_id subscription_instance_id`)

func (l Line) integer(name string) int64 {
	number, err := strconv.ParseInt(l[name], 10, 64)
	if err != nil {
		panic(fmt.Sprintf("%s of a line: %v", name, err))
	}
	return number
}

// With is the line with some columns set; an empty text makes a column null.
func (l Line) With(columns Line) Line {
	changed := maps.Clone(l)
	for name, value := range columns {
		changed[name] = value
		if value == "" {
			delete(changed, name)
		}
	}
	return changed
}

// At reads a time as "2026-12-30T10:00" in UTC.
func At(text string) time.Time {
	at, err := time.Parse("2006-01-02T15:04", text)
	if err != nil {
		panic(err)
	}
	return at
}

func micros(at time.Time) string { return strconv.FormatInt(at.UnixMicro(), 10) }

// Charge is an hour of a charge without a project, a service or a price: its cost
// is its list price and its price.
func Charge(start, bill, cost string, exported int64) Line {
	hour := At(start)
	return Line{"billing_account_id": Account, "invoice_month": bill, "cost_type": "regular",
		"usage_start_us": micros(hour), "usage_end_us": micros(hour.Add(time.Hour)), "export_us": strconv.FormatInt(exported, 10),
		"project":        `{"id":null,"number":null,"name":null,"ancestry_numbers":null,"ancestors":[]}`,
		"project_labels": "[]", "labels": "[]", "system_labels": "[]", "tags": "[]", "credits": "[]",
		"currency": "USD", "conversion_rate": "1", "cost": cost, "cost_at_list": cost, "cost_at_effective_price_default": cost,
		"transaction_type": "GOOGLE", "publisher_type": "GOOGLE"}
}

func inProject(id, team string) Line {
	project := Line{"project_id": id, "project_name": id,
		"project": fmt.Sprintf(`{"id":%q,"number":"1","name":%q,"ancestry_numbers":"/1/","ancestors":[]}`, id, id)}
	if team != "" {
		project["project_labels"] = fmt.Sprintf(`[{"key":"team","value":%q}]`, team)
	}
	return project
}

func service(name, sku string) Line {
	return Line{"service_id": "SVC-" + name, "service_description": name, "sku_id": "SKU-" + sku, "sku_description": sku, "tier_start_amount": "0"}
}

func measured(amount, unit, priced, pricedUnit string) Line {
	return Line{"usage_amount": amount, "usage_unit": unit, "pricing_amount": priced, "pricing_unit": pricedUnit}
}

func label(key, value string) Line {
	return Line{"labels": fmt.Sprintf(`[{"key":%q,"value":%q}]`, key, value)}
}

func credit(kind, amount string) string {
	return fmt.Sprintf(`{"type":%q,"id":null,"full_name":null,"name":%q,"amount":%q}`, kind, kind, amount)
}

func credits(all ...string) Line { return Line{"credits": "[" + strings.Join(all, ",") + "]"} }

// of is a charge with more of its columns.
func of(line Line, more ...Line) Line {
	for _, columns := range more {
		line = line.With(columns)
	}
	return line
}

// FirstBillNewest is the export time of GB's newest line.
const FirstBillNewest = 1_798_864_512_329_528

// GB is the plan's fixture: the first lines of an export that was switched on during 29 December.
func GB() []Line {
	shop := inProject("shop-prod", "")
	shop["region"], shop["location"] = "us-central1", "us-central1"
	cluster := label("goog-k8s-cluster-name", "shop")
	core := of(service("Compute Engine", "N2 Instance Core running in Americas"), measured("14400", "seconds", "4", "hour"), cluster, shop)
	memory := of(service("Compute Engine", "N2 Instance Ram running in Americas"), measured("61847529062400", "byte-seconds", "16", "gibibyte hour"), cluster, shop)
	storage := of(service("Cloud Storage", "Standard Storage US"), shop)
	exported := func(number int64) int64 { return FirstBillNewest - 8 + number }
	return []Line{
		of(Charge("2026-11-15T10:00", "202612", "-0.3", exported(1)), storage,
			Line{"cost_type": "adjustment", "adjustment_type": "USAGE_CORRECTION", "adjustment_mode": "PARTIAL_CORRECTION"}),
		of(Charge("2026-12-29T22:00", "202612", "0.4", exported(2)), core),
		of(Charge("2026-12-30T10:00", "202612", "0.4", exported(3)), core),
		of(Charge("2026-12-30T10:00", "202612", "0.08", exported(4)), memory),
		of(Charge("2026-12-30T10:00", "202612", "0.05", exported(5)), shop, Line{"cost_type": "tax"}),
		of(Charge("2027-01-01T05:00", "202612", "0.5", exported(6)), storage, measured("57518202028032000", "byte-seconds", "20", "gibibyte month"), credits(credit("PROMOTION", "-0.2"))),
		of(Charge("2027-01-01T08:00", "202701", "0.4", exported(7)), core),
		of(Charge("2027-01-02T03:00", "202701", "0.4", exported(8)), core),
	}
}

// GM is the bill of cases-gcp.md §5: November 2026, 192.99 in all.
func GM() []Line {
	pay, data := inProject("p1", "pay"), inProject("p2", "data")
	compute := func(sku string) Line { return service("Compute Engine", sku) }
	planned := Line{"consumption_model_id": "MODEL-1", "consumption_model_description": "Compute Flexible CUDs 1 Year", "applied_subscription_instance_id": "subscriptions/s1"}
	fee := func(subscription string) Line { return Line{"subscription_instance_id": subscription} }
	charge := func(number int64, cost string) Line {
		return Charge("2026-11-15T10:00", "202611", cost, At("2026-12-03T12:00").UnixMicro()+number)
	}
	return []Line{
		of(charge(1, "100"), pay, compute("N2 core"), measured("3600000", "seconds", "1000", "hour"), Line{"cost_at_list": "125"},
			credits(credit("SUSTAINED_USAGE_DISCOUNT", "-10"), credit("PROMOTION", "-8"))),
		of(charge(2, "30"), pay, compute("N2 core"), measured("1440000", "seconds", "400", "hour"), planned, Line{"cost_at_list": "50", "cost_at_effective_price_default": "40"}),
		of(charge(3, "30"), pay, compute("Commitment fee 1"), measured("108000", "seconds", "30", "hour"), fee("subscriptions/s1"), credits(credit("FEE_UTILIZATION_OFFSET", "-30"))),
		of(charge(4, "6"), compute("Commitment fee 1"), measured("21600", "seconds", "6", "hour"), fee("subscriptions/s1")),
		of(charge(5, "20"), data, service("Cloud Storage", "Standard Storage"), measured("2.783138807808e+18", "byte-seconds", "1000", "gibibyte month"), credits(credit("FREE_TIER", "-5"))),
		of(charge(6, "40"), data, compute("E2 core"), measured("3600000", "seconds", "1000", "hour"), credits(credit("COMMITTED_USAGE_DISCOUNT", "-40"))),
		of(charge(7, "25"), data, compute("Commitment fee 2"), measured("3600000", "seconds", "1000", "hour"), fee("subscriptions/s2")),
		of(charge(8, "10"), compute("Commitment fee 2"), measured("1440000", "seconds", "400", "hour"), fee("subscriptions/s2")),
		of(charge(9, "15"), data, service("Example SaaS", "Seats"), measured("15", "count", "15", "count"), Line{"transaction_type": "THIRD_PARTY_RESELLER", "publisher_type": "PARTNER", "seller_name": "Example Seller Ltd"}),
		of(Charge("2026-10-20T10:00", "202611", "-4", At("2026-12-03T12:00").UnixMicro()+10), data, service("Cloud Storage", "Standard Storage"),
			Line{"cost_type": "adjustment", "adjustment_type": "USAGE_CORRECTION", "adjustment_mode": "PARTIAL_CORRECTION"}),
		of(charge(11, "12"), pay, Line{"cost_type": "tax"}),
		of(charge(12, "2"), data, Line{"cost_type": "tax"}),
		of(charge(13, "-0.01"), Line{"cost_type": "rounding_error"}),
	}
}

// GK is the cluster bill of cases-gcp.md §5: 20 November, two clusters.
func GK() []Line {
	project := inProject("p1", "")
	line := func(number int64, sku, cluster, amount, unit, cost string) Line {
		charge := of(Charge("2026-11-20T10:00", "202611", cost, At("2026-11-21T12:00").UnixMicro()+number), project,
			service("Compute Engine", sku), Line{"usage_amount": amount, "usage_unit": unit})
		if cluster != "" {
			charge = charge.With(label("goog-k8s-cluster-name", cluster))
		}
		return charge
	}
	return []Line{
		line(1, "N2 Instance Core running in Americas", "shop", "14400", "seconds", "0.4"),
		line(2, "N2 Instance Ram running in Americas", "shop", "61847529062400", "byte-seconds", "0.08"),
		line(3, "E2 Instance Core running in Americas", "batch", "7200", "seconds", "0.05"),
		line(4, "E2 Instance Ram running in Americas", "batch", "30923764531200", "byte-seconds", "0.03"),
		line(5, "N2 Instance Core running in Americas", "shop", "3600", "seconds", "0.06").With(Line{"consumption_model_id": "MODEL-1",
			"consumption_model_description": "Compute Flexible CUDs 1 Year", "applied_subscription_instance_id": "subscriptions/s1"}),
		line(6, "Commitment fee 1", "", "3600", "seconds", "0.1").With(credits(credit("FEE_UTILIZATION_OFFSET", "-0.06"))).With(Line{"subscription_instance_id": "subscriptions/s1"}),
	}
}
