"""
reporters/reporters.py
----------------------
Two reporters:
  ConsoleReporter : pretty-prints results to terminal
  JsonReporter    : writes machine-readable JSON for downstream systems
                    (Grafana, alerting, CI/CD pipeline gates)
"""

import json
import os
from datetime import datetime
from typing import List
from checks.health_checks import TableHealthReport


class ConsoleReporter:
    """Pretty-prints health report to terminal with colour coding."""

    COLORS = {
        "PASS": "\033[92m",   # green
        "WARN": "\033[93m",   # yellow
        "FAIL": "\033[91m",   # red
        "RESET": "\033[0m",
        "BOLD": "\033[1m",
        "CYAN": "\033[96m",
        "DIM": "\033[2m",
    }

    def _c(self, status, text):
        c = self.COLORS
        color = c.get(status, c["RESET"])
        return f"{color}{text}{c['RESET']}"

    def print(self, reports: List[TableHealthReport]):
        c = self.COLORS

        # ── Summary header ────────────────────────────────────────────────────
        total   = len(reports)
        passed  = sum(1 for r in reports if r.overall == "PASS")
        warned  = sum(1 for r in reports if r.overall == "WARN")
        failed  = sum(1 for r in reports if r.overall == "FAIL")

        print(f"\n{c['BOLD']}{'═'*62}{c['RESET']}")
        print(f"{c['BOLD']}  LAKEHOUSE HEALTH REPORT — SUMMARY{c['RESET']}")
        print(f"{'═'*62}")
        print(f"  Total tables : {total}")
        print(f"  {self._c('PASS', f'✅ PASS  : {passed}')}")
        print(f"  {self._c('WARN', f'⚠️  WARN  : {warned}')}")
        print(f"  {self._c('FAIL', f'❌ FAIL  : {failed}')}")
        print(f"{'═'*62}\n")

        # ── Per-table detail ──────────────────────────────────────────────────
        for report in reports:
            status_color = self.COLORS.get(report.overall, self.COLORS["RESET"])
            print(f"{c['BOLD']}{'─'*62}{c['RESET']}")
            print(f"{c['BOLD']}  TABLE: {report.table_name:<30}{c['RESET']}"
                  f"  [{status_color}{report.overall}{c['RESET']}]")
            print(f"{c['DIM']}  Path   : {report.table_path}{c['RESET']}")
            print(f"{c['DIM']}  Checked: {report.checked_at}{c['RESET']}")
            print(f"  Checks : "
                  f"{self._c('PASS', str(report.pass_count) + ' passed')}  "
                  f"{self._c('WARN', str(report.warn_count) + ' warned')}  "
                  f"{self._c('FAIL', str(report.fail_count) + ' failed')}")
            print()

            for result in report.results:
                icon  = result.emoji
                color = self.COLORS.get(result.status, self.COLORS["RESET"])
                print(f"    {icon} {color}{result.check_name:<28}{c['RESET']} "
                      f"{result.message}")
                if result.recommendation:
                    print(f"       {c['DIM']}→ {result.recommendation}{c['RESET']}")
            print()

        # ── Action items ──────────────────────────────────────────────────────
        action_items = [
            (r.table_name, res)
            for r in reports
            for res in r.results
            if res.status in ("WARN", "FAIL") and res.recommendation
        ]

        if action_items:
            print(f"{c['BOLD']}{'═'*62}{c['RESET']}")
            print(f"{c['BOLD']}  ACTION ITEMS{c['RESET']}")
            print(f"{'═'*62}")
            for table, result in action_items:
                color = self.COLORS.get(result.status, self.COLORS["RESET"])
                print(f"\n  [{color}{result.status}{c['RESET']}] "
                      f"{c['BOLD']}{table}{c['RESET']} — {result.check_name}")
                print(f"  {result.recommendation}")
            print()


class JsonReporter:
    """
    Writes health report as JSON.
    Use this to:
      - Feed into a Grafana dashboard
      - Gate a CI/CD pipeline (fail build if FAIL status)
      - Store history in a monitoring table
    """

    def write(self, reports: List[TableHealthReport], output_path: str):
        os.makedirs(os.path.dirname(output_path), exist_ok=True)

        payload = {
            "generated_at": datetime.now().isoformat(),
            "summary": {
                "total_tables": len(reports),
                "passed":  sum(1 for r in reports if r.overall == "PASS"),
                "warned":  sum(1 for r in reports if r.overall == "WARN"),
                "failed":  sum(1 for r in reports if r.overall == "FAIL"),
                "overall": "FAIL" if any(r.overall == "FAIL" for r in reports)
                           else "WARN" if any(r.overall == "WARN" for r in reports)
                           else "PASS"
            },
            "tables": []
        }

        for report in reports:
            payload["tables"].append({
                "table_name":  report.table_name,
                "table_path":  report.table_path,
                "checked_at":  report.checked_at,
                "overall":     report.overall,
                "pass_count":  report.pass_count,
                "warn_count":  report.warn_count,
                "fail_count":  report.fail_count,
                "checks": [
                    {
                        "check_name":     r.check_name,
                        "status":         r.status,
                        "metric_value":   r.metric_value,
                        "threshold":      r.threshold,
                        "message":        r.message,
                        "recommendation": r.recommendation,
                        "details":        r.details
                    }
                    for r in report.results
                ]
            })

        with open(output_path, "w") as f:
            json.dump(payload, f, indent=2)

        print(f"\n  📄 JSON report written: {output_path}")
        return payload
