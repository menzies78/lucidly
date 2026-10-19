import { json, type LoaderFunctionArgs } from "@remix-run/node";
import { timingSafeEqual } from "node:crypto";
import db from "../db.server";
import { buildOrderExplorerData } from "../services/orderExplorerData.server";
import { shopLocalDayKey, shopRangeBounds } from "../utils/shopTime.server";

// Read-only export of a shop's Meta claims for an external dashboard - first user:
// Vollebak's "Google vs Meta" overlap page (Apps Script). Rows come straight from
// buildOrderExplorerData, so tags/confidence/method are exactly what Order Explorer shows.
//
// Lives under /api/* (no embedded-admin session); guarded instead by a static bearer
// token AND a shop allowlist, both Fly secrets:
//   LUCIDLY_EXPORT_TOKEN = <random 40+ chars>
//   LUCIDLY_EXPORT_SHOPS = vollebak.myshopify.com   (comma-separated)
// Customer names, emails, cities and products never leave - order number, time, value,
// tag and Meta campaign/ad set/ad only.
//
// GET /api/export/meta-claims?shop=vollebak.myshopify.com&from=2026-09-01&to=2026-10-19
//   Authorization: Bearer <LUCIDLY_EXPORT_TOKEN>
const YMD = /^\d{4}-\d{2}-\d{2}$/;

function tokenOk(header: string | null): boolean {
  const expected = process.env.LUCIDLY_EXPORT_TOKEN || "";
  const got = (header || "").replace(/^Bearer\s+/i, "");
  // timingSafeEqual throws on length mismatch - guard first.
  if (!expected || got.length !== expected.length) return false;
  return timingSafeEqual(Buffer.from(got), Buffer.from(expected));
}

export const loader = async ({ request }: LoaderFunctionArgs) => {
  if (!tokenOk(request.headers.get("authorization"))) return new Response("unauthorized", { status: 401 });

  const url = new URL(request.url);
  const shopDomain = url.searchParams.get("shop") || "";
  const fromKey = url.searchParams.get("from") || "";
  const toKey = url.searchParams.get("to") || "";
  const allowed = (process.env.LUCIDLY_EXPORT_SHOPS || "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!allowed.includes(shopDomain)) return new Response("shop not allowed", { status: 403 });
  if (!YMD.test(fromKey) || !YMD.test(toKey) || fromKey > toKey) return new Response("from, to (yyyy-mm-dd) required", { status: 400 });

  const shop = await db.shop.findUnique({ where: { shopDomain } });
  if (!shop) return new Response("unknown shop", { status: 404 });
  const tz = shop.shopifyTimezone || "UTC";
  const { gte: fromDate, lte: toDate } = shopRangeBounds(tz, fromKey, toKey);

  const { rows } = await buildOrderExplorerData({
    shopDomain, fromDate, toDate, fromKey, toKey, tz,
    shopifyCurrency: shop.shopifyCurrency, tagFilter: "meta", campaignFilter: "all",
  });

  // Meta coverage for the CURRENT ad account: insights exist from its first synced day.
  // A day before that is "no Meta data", not "Meta claimed nothing".
  const [firstInsight, spendRows] = await Promise.all([
    db.metaInsight.findFirst({ where: { shopDomain }, orderBy: { date: "asc" }, select: { date: true } }),
    db.metaInsight.findMany({
      where: { shopDomain, date: { gte: fromDate, lte: toDate }, spend: { gt: 0 } },
      select: { date: true, spend: true },
    }),
  ]);
  const spend: Record<string, number> = {};
  for (const r of spendRows) {
    const d = shopLocalDayKey(tz, r.date);
    spend[d] = Math.round(((spend[d] || 0) + r.spend) * 100) / 100;
  }

  return json({
    shop: shopDomain,
    timezone: tz,
    metaAdAccountId: shop.metaAdAccountId,
    lastMetaSync: shop.lastMetaSync,
    lastOrderSync: shop.lastOrderSync,
    firstInsightDay: firstInsight ? shopLocalDayKey(tz, firstInsight.date) : null,
    claims: rows.filter((r: any) => r.orderNumber).map((r: any) => ({
      order: r.orderNumber, createdAt: r.createdAtISO, value: r.revenue, tag: r.tag,
      source: r.attributionSource, confidence: r.confidence, method: r.method,
      window: r.mechanism, campaign: r.campaign, adSet: r.adSet, ad: r.adName,
    })),
    // Meta conversions Lucidly could not pin to an order (confidence 0), per day.
    unmatched: rows.filter((r: any) => !r.orderNumber).map((r: any) => ({
      date: r.date, value: r.revenue, campaign: r.campaign, adSet: r.adSet, ad: r.adName,
    })),
    spend,
  });
};
