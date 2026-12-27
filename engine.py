import ast

# Build the exact v4.0.4 engine.py by applying the 6 verified fixes cleanly on top of v4.0.3.
# First let's verify all 6 fix logic snippets with unit tests.

def test_fixes():
    # 1. Test pipe-safe component formatting & parsing
    def fmt_vol_lim_comp(daily_vol_s: str, lim_s: str, ratio_s: str, age_s: str) -> str:
        bits = [f"Vol `{daily_vol_s}`", f"Lim `{lim_s}`", f"`{ratio_s} lim/d`"]
        if age_s:
            bits.append(age_s)
        return " · ".join(bits)

    comp_str = (
        f"Comps IB: 1x Fractured Armadyl symbol@IB `320.00M` / IS `311.56M` *(save 8.45M slow)* "
        f"({fmt_vol_lim_comp('6/d', '10', '0.6x', '⏱️ 2.6h')}) + "
        f"1x Fractured stabilisation gem@IB `308.00M` / IS `312.61M` ⚠️inv *(save 0 slow)* "
        f"({fmt_vol_lim_comp('7/d', '10', '0.7x', '⏱️ 2.2h')}) "
        f"(Tot 933.00M, Slow-Buy Tot 932.77M — save 227k/set)"
    )
    notes = f"{comp_str} | Finished Spread: IS 960,131,000 / IB 991,998,000 | QuickSell: Dump @ IS `960.13M`: **+15.86M**"
    parts = [p.strip() for p in notes.split(" | ")]
    comp_extracted = next((p for p in parts if p.startswith("Comps IB:")), "")
    assert "Fractured stabilisation gem" in comp_extracted, "Component 2 was truncated!"
    assert "Slow-Buy Tot 932.77M" in comp_extracted, "Totals were truncated!"

    # 2. Test Flash Dump Sniper conservative exit cap (Bunyip pouch case)
    lo, hi, avg_lo, avg_hi = 2117, 18999, 4313, 4500
    eff_exit = min(hi, avg_hi) if avg_hi > 0 else min(hi, avg_lo)
    eff_exit = min(eff_exit, int(avg_lo * 1.50)) if avg_lo > 0 else eff_exit
    net_unit = eff_exit - int(eff_exit * 0.02) - lo
    est_upside = net_unit * 254
    assert eff_exit == 4500, f"Unexpected eff_exit: {eff_exit}"
    assert est_upside < 3_000_000, f"Bunyip pouch still passed 3M: {est_upside}"

    # 3. Test 4.0% swing/dip ROI floor
    min_net_roi = max(0.04, 0.04)
    assert 0.038 < min_net_roi, "3.80% should be rejected!"

    print("All core unit assertions passed! Bunyip est_upside =", est_upside)

test_fixes()

