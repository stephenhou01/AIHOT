// Background and community discussion shown under a daily's entries. Everything here is read from what
// the database already holds, or from Hacker News discussions a scheduled job stored earlier: a reader
// opening the daily never triggers an outside request or a model call.
import { sql } from "../db.ts";
import { guardedFetch } from "../lib/http-fetch.ts";
import { collapseWhitespace, stripTags, truncate } from "../lib/text.ts";
import { storyTexts } from "../publication/story-text.ts";
import { logError } from "../lib/log-error.ts";

export interface EntryBackground {
  text: string;
  /** "story": the event's digest; "reports": earlier reports of the same event; "earlier": the earlier daily that covered it. */
  kind: "story" | "reports" | "earlier";
  /** The earlier daily's date, for kind "earlier". */
  issue?: string;
}

export interface DiscussionPost {
  sourceName: string;
  title: string;
  url: string;
}

export interface HackerNewsDiscussion {
  id: number;
  title: string;
  url: string;
  points: number;
  commentCount: number;
  comments: Array<{ author: string; text: string }>;
}

export interface EntryDiscussion {
  participants?: number;
  posts?: DiscussionPost[];
  hackerNews?: HackerNewsDiscussion;
}

export interface EntryContext {
  background?: EntryBackground;
  discussion?: EntryDiscussion;
}

const HN_KEY = (itemId: string) => `discussion.hn.${itemId}`;
const BACKGROUND_CHARS = 220;
const COMMENT_CHARS = 280;
const COMMENTS_SHOWN = 3;
const POSTS_SHOWN = 3;

interface StoredHn {
  checkedAt: string;
  hn: HackerNewsDiscussion | null;
}

/**
 * Context for the daily entries named by item id. `entries` carries each entry's stored story and
 * follow-up, so background can fall back to the earlier daily that covered the event.
 */
export async function dailyContext(
  entries: Array<{ itemId: string | null; storyPublicId?: string | null; followUp?: string | null; summary?: string | null }>,
  windowStart: Date | null,
): Promise<Map<string, EntryContext>> {
  const ids = [...new Set(entries.map((e) => e.itemId).filter((id): id is string => !!id))];
  const out = new Map<string, EntryContext>();
  if (ids.length === 0) return out;

  const stories = await sql<{ article_id: string; story_id: number | null; story_public_id: string | null }[]>`
    SELECT p.article_id, f.story_id, st.public_id::text AS story_public_id
    FROM publications p
    LEFT JOIN facts f ON f.id = p.fact_id
    LEFT JOIN stories st ON st.id = f.story_id AND st.merged_into IS NULL
    WHERE p.article_id = ANY(${ids}::text[])`;
  const storyOf = new Map(stories.map((s) => [s.article_id, s.story_id === null ? null : Number(s.story_id)]));
  const storyIds = [...new Set([...storyOf.values()].filter((id): id is number => id !== null))];

  const texts = storyIds.length ? await storyTexts(storyIds) : new Map<number, { digest: string | null }>();
  type SignalRow = { story_id: number; article_id: string; title: string; url: string; source_name: string; participant_key: string };
  const [signals, cached, earlier, reports] = await Promise.all([
    storyIds.length
      ? sql<SignalRow[]>`
        SELECT ss.story_id, a.id AS article_id, a.title, a.url, s.name AS source_name, ss.participant_key
        FROM story_signals ss JOIN articles a ON a.id = ss.article_id JOIN sources s ON s.id = a.source_id
        LEFT JOIN publications p ON p.article_id = a.id
        WHERE ss.story_id = ANY(${storyIds}::bigint[]) AND s.participation_mode = 'hot_signal'
          AND coalesce(p.visibility, 'public') <> 'withdrawn'
          ${windowStart ? sql`AND ss.observed_at >= ${new Date(windowStart.getTime() - 86400000)}` : sql``}
        ORDER BY ss.observed_at DESC`
      : ([] as SignalRow[]),
    sql<{ key: string; value: StoredHn }[]>`SELECT key, value FROM settings WHERE key = ANY(${ids.map(HN_KEY)}::text[])`,
    earlierCoverage(entries),
    storyIds.length
      ? sql<{ story_id: number; article_id: string; title: string; source_name: string }[]>`
        SELECT DISTINCT ON (f.story_id, p.article_id) f.story_id, p.article_id, p.title, s.name AS source_name
        FROM facts f JOIN fact_articles fa ON fa.fact_id = f.id JOIN publications p ON p.article_id = fa.article_id
        JOIN sources s ON s.id = p.source_id
        WHERE f.story_id = ANY(${storyIds}::bigint[]) AND p.visibility <> 'withdrawn' AND s.participation_mode = 'editorial'
        ORDER BY f.story_id, p.article_id, p.timeline_at`
      : ([] as Array<{ story_id: number; article_id: string; title: string; source_name: string }>),
  ]);

  const hnOf = new Map(cached.map((c) => [c.key.slice(HN_KEY("").length), c.value?.hn ?? null]));
  const byStory = new Map<number, typeof signals>();
  for (const s of signals) byStory.set(Number(s.story_id), [...(byStory.get(Number(s.story_id)) ?? []), s]);

  for (const e of entries) {
    if (!e.itemId || out.has(e.itemId)) continue;
    const storyId = storyOf.get(e.itemId) ?? null;
    const ctx: EntryContext = {};
    const digest = storyId === null ? null : texts.get(storyId)?.digest ?? null;
    if (digest && collapseWhitespace(digest) !== collapseWhitespace(e.summary ?? "")) {
      ctx.background = { text: truncate(collapseWhitespace(digest), BACKGROUND_CHARS), kind: "story" };
    } else if (storyId !== null && reports.some((r) => Number(r.story_id) === storyId && r.article_id !== e.itemId)) {
      const others = reports.filter((r) => Number(r.story_id) === storyId && r.article_id !== e.itemId).slice(0, 3);
      ctx.background = { text: truncate(others.map((r) => `${r.title}（${r.source_name}）`).join("；"), BACKGROUND_CHARS), kind: "reports" };
    } else if (e.followUp && earlier.has(e.followUp + "|" + (e.storyPublicId ?? ""))) {
      ctx.background = { text: earlier.get(e.followUp + "|" + (e.storyPublicId ?? ""))!, kind: "earlier", issue: e.followUp };
    }
    const posts = storyId === null ? [] : byStory.get(storyId) ?? [];
    const hn = hnOf.get(e.itemId) ?? null;
    if (posts.length || hn) {
      const discussion: EntryDiscussion = {};
      if (posts.length) {
        discussion.participants = new Set(posts.map((p) => p.participant_key)).size;
        discussion.posts = posts.slice(0, POSTS_SHOWN).map((p) => ({ sourceName: p.source_name, title: p.title, url: p.url }));
      }
      if (hn) discussion.hackerNews = hn;
      ctx.discussion = discussion;
    }
    if (ctx.background || ctx.discussion) out.set(e.itemId, ctx);
  }
  return out;
}

/** Headlines the earlier dailies used for the events their follow-ups point back to, keyed "date|storyPublicId". */
async function earlierCoverage(entries: Array<{ storyPublicId?: string | null; followUp?: string | null }>): Promise<Map<string, string>> {
  const keys = [...new Set(entries.map((e) => e.followUp).filter((k): k is string => !!k))];
  const out = new Map<string, string>();
  if (keys.length === 0) return out;
  const rows = await sql<{ key: string; content: Record<string, any> }[]>`SELECT key, content FROM reports WHERE kind = 'daily' AND key = ANY(${keys}::text[])`;
  for (const row of rows) {
    const items = [...(row.content.sections ?? []).flatMap((s: any) => s.items ?? []), ...(row.content.flashes ?? [])];
    for (const it of items) {
      if (it.storyPublicId && it.title) out.set(`${row.key}|${it.storyPublicId}`, String(it.title));
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Hacker News lookup (scheduled; public Algolia API, no key)
// ---------------------------------------------------------------------------

const HN_SEARCH = "https://hn.algolia.com/api/v1/search";
const HN_ITEM = "https://hn.algolia.com/api/v1/items/";
/** Discussions older than this before the entry are about something else with the same address. */
const HN_WINDOW_MS = 14 * 86400000;
/** A stored answer is looked up again after this long, while the entry is still in a recent daily. */
const HN_REFRESH_MS = 12 * 3600000;

function canonicalUrl(url: string): string | null {
  try {
    const u = new URL(url);
    u.hash = "";
    u.hostname = u.hostname.toLowerCase().replace(/^www\./, "");
    for (const k of [...u.searchParams.keys()]) if (/^(utm_|ref$|ref_src$|source$)/i.test(k)) u.searchParams.delete(k);
    return `${u.hostname}${u.pathname.replace(/\/$/, "")}${u.search}`.toLowerCase();
  } catch {
    return null;
  }
}

/** Hacker News comment HTML writes apostrophes and slashes as numeric entities, which stripTags leaves. */
function decodeNumericEntities(text: string): string {
  return text
    .replace(/&#x([0-9a-f]+);/gi, (m, hex: string) => safeCodePoint(parseInt(hex, 16), m))
    .replace(/&#(\d+);/g, (m, dec: string) => safeCodePoint(Number(dec), m))
    .replace(/&quot;/g, '"').replace(/&lt;/g, "<").replace(/&gt;/g, ">");
}

function safeCodePoint(code: number, original: string): string {
  try {
    return code > 0 && code <= 0x10ffff ? String.fromCodePoint(code) : original;
  } catch {
    return original;
  }
}

async function getJson(url: string): Promise<any> {
  const res = await guardedFetch(url, { timeoutMs: 15000, headers: { accept: "application/json" } });
  if (res.status !== 200) throw new Error(`Hacker News lookup failed: HTTP ${res.status}`);
  return JSON.parse(res.text());
}

/** The Hacker News story that submitted this address, with its top comments; null when there is none. */
export async function lookupHackerNews(url: string, publishedAt: Date | null): Promise<HackerNewsDiscussion | null> {
  const want = canonicalUrl(url);
  if (!want) return null;
  // Search by the address without its scheme, the way the index stores it.
  const found = await getJson(`${HN_SEARCH}?tags=story&restrictSearchableAttributes=url&hitsPerPage=20&query=${encodeURIComponent(want)}`);
  const hits: any[] = (found.hits ?? []).filter((h: any) => typeof h.url === "string" && canonicalUrl(h.url) === want);
  const near = publishedAt
    ? hits.filter((h) => Math.abs(Date.parse(h.created_at) - publishedAt.getTime()) <= HN_WINDOW_MS)
    : hits;
  const best = near.sort((a, b) => (b.num_comments ?? 0) - (a.num_comments ?? 0))[0];
  if (!best) return null;
  const id = Number(best.objectID);
  const comments: HackerNewsDiscussion["comments"] = [];
  if ((best.num_comments ?? 0) > 0) {
    const item = await getJson(`${HN_ITEM}${id}`);
    for (const c of item.children ?? []) {
      if (comments.length >= COMMENTS_SHOWN) break;
      const text = typeof c.text === "string" ? collapseWhitespace(decodeNumericEntities(stripTags(c.text))) : "";
      if (!text || !c.author) continue;
      comments.push({ author: String(c.author), text: truncate(text, COMMENT_CHARS) });
    }
  }
  return {
    id,
    title: String(best.title ?? ""),
    url: `https://news.ycombinator.com/item?id=${id}`,
    points: Number(best.points ?? 0),
    commentCount: Number(best.num_comments ?? 0),
    comments,
  };
}

/**
 * Looks up Hacker News discussions for the entries of the latest dailies and stores what it found
 * (also "none"), so the daily page can show it. Off unless DISCUSSION_LOOKUP_ENABLED=true.
 */
export async function refreshDailyDiscussions(limit = 30): Promise<{ checked: number; found: number; failed: number }> {
  const issues = await sql<{ content: Record<string, any> }[]>`SELECT content FROM reports WHERE kind = 'daily' ORDER BY key DESC LIMIT 3`;
  const ids = [...new Set(issues.flatMap((r) => [
    ...(r.content.sections ?? []).flatMap((s: any) => s.items ?? []),
    ...(r.content.flashes ?? []),
  ]).map((i: any) => i.itemId).filter(Boolean))] as string[];
  if (ids.length === 0) return { checked: 0, found: 0, failed: 0 };
  const [items, stored] = await Promise.all([
    sql<{ id: string; url: string; published_at: Date | null }[]>`SELECT article_id AS id, url, published_at FROM publications WHERE article_id = ANY(${ids}::text[]) AND visibility = 'public'`,
    sql<{ key: string; value: StoredHn }[]>`SELECT key, value FROM settings WHERE key = ANY(${ids.map(HN_KEY)}::text[])`,
  ]);
  const checkedAt = new Map(stored.map((s) => [s.key, Date.parse(s.value?.checkedAt ?? "")]));
  const due = items.filter((i) => !(Date.now() - (checkedAt.get(HN_KEY(i.id)) ?? 0) < HN_REFRESH_MS)).slice(0, limit);
  let found = 0;
  let failed = 0;
  for (const item of due) {
    try {
      const hn = await lookupHackerNews(item.url, item.published_at);
      if (hn) found++;
      const value: StoredHn = { checkedAt: new Date().toISOString(), hn };
      await sql`INSERT INTO settings (key, value, updated_by) VALUES (${HN_KEY(item.id)}, ${sql.json(value as never)}, 'discussion')
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`;
    } catch (error) {
      failed++;
      console.error("[discussion] hacker news", item.id, logError(error));
    }
  }
  return { checked: due.length, found, failed };
}

export const discussionLookupEnabled = () => process.env.DISCUSSION_LOOKUP_ENABLED === "true";
