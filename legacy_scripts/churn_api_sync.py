import json, os, sys, math, datetime

INPUT_FILE = "legacy_scripts/sample_api_payload.json"
OUT_FILE = "legacy_scripts/high_risk_report.json"

results = []
errors = 0

def get_data():
    print("Starting data pull at", datetime.datetime.now())
    print("Reading local file: " + INPUT_FILE)
    f = open(INPUT_FILE, "r")
    d = json.load(f)
    f.close()
    return d

def calc_score(row):
    global errors
    s = 0
    try:
        arpu = float(row["monthly_arpu"])
    except:
        print("BAD ARPU for " + row["account_id"] + " (" + row["email"] + "), defaulting to 0")
        errors = errors + 1
        arpu = 0

    if row["tenure_months"] < 6:
        s += 30
    elif row["tenure_months"] < 12:
        s += 15

    if row["support_tickets_30d"] >= 4:
        s += 35
    elif row["support_tickets_30d"] >= 2:
        s += 15

    if row["dropped_call_rate"] > 0.05:
        s += 20

    if row["autopay_enabled"] == False:
        s += 10

    if row["promo_expiring_days"] <= 14:
        s += 15

    if s > 100:
        s = 100

    # revenue at risk heuristic
    rev_risk = round(arpu * 12 * (s / 100.0), 2)
    return s, rev_risk

def run():
    data = get_data()
    subs = data["subscribers"]
    print("Loaded " + str(len(subs)) + " subscribers")
    total_rev_risk = 0

    for x in subs:
        score, rev = calc_score(x)
        tier = "LOW"
        if score >= 70:
            tier = "HIGH"
        elif score >= 40:
            tier = "MEDIUM"

        print("Account:", x["account_id"], "Name:", x["customer_name"], "Phone:", x["phone"], "Score:", score, "Tier:", tier)

        if tier == "HIGH" or tier == "MEDIUM":
            results.append({
                "account_id": x["account_id"],
                "plan_tier": x["plan_tier"],
                "risk_score": score,
                "risk_tier": tier,
                "annual_rev_at_risk": rev
            })
            total_rev_risk += rev

    # sort highest risk first
    results.sort(key=lambda r: r["risk_score"], reverse=True)

    summary = {
        "generated_at": str(datetime.datetime.now()),
        "total_processed": len(subs),
        "flagged_count": len(results),
        "parse_errors": errors,
        "total_annual_rev_at_risk": round(total_rev_risk, 2),
        "flagged_accounts": results
    }

    f = open(OUT_FILE, "w")
    json.dump(summary, f, indent=2)
    f.close()
    print("Done!! Saved report to", OUT_FILE)
    print("Total annual revenue at risk: $" + str(round(total_rev_risk, 2)))

run()
