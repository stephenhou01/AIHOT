// A daily shows the background and community discussion the database already holds for its entries,
// and the Hacker News discussion stored earlier by the lookup job.
import "./setup.ts";
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { closeDb, sql } from "@aihot/backend/db";
import { upsertMaterial } from "@aihot/backend/content/materials";
import { stopBoss } from "@aihot/backend/jobs/queue";
import { publishArticle } from "@aihot/backend/publication/publish";
import { loadReport } from "@aihot/backend/publication/reports";

const T = Date.now().toString(36);
const NEWS = `test-context-news-${T}`;
const TALK = `test-context-talk-${T}`;
const KEY = "2019-03-05";
let lead = "";

async function article(sourceId: string, label: string, title: string): Promise<string> {
  const at = new Date("2019-03-04T12:00:00Z");
  const { articleId } = await upsertMaterial({
    sourceId, url: `https://example.com/context-${T}-${label}`, title,
    bodyText: `${title} body`, bodyStatus: "ok", publishedAt: at, discoveredAt: at, via: "fetch",
  });
  return articleId;
}

before(async () => {
  await sql`INSERT INTO sources (id, name, kind, tier, participation_mode, next_fetch_at) VALUES
    (${NEWS}, 'Context news', 'rss', 'T1', 'editorial', '2100-01-01'),
    (${TALK}, 'Context forum', 'rss', 'T2', 'hot_signal', '2100-01-01')`;
  lead = await article(NEWS, "lead", "Lead report");
  await sql`INSERT INTO analyses (article_id, input_revision, origin, relevance, category, title_zh, summary_zh, score, selected)
            VALUES (${lead}, 1, 'rule', 'pass', 'ai-models', '头条标题', '头条摘要', 90, true)`;
  await publishArticle(lead, { now: new Date("2019-03-04T13:00:00Z") });
  const other = await article(NEWS, "other", "Earlier report of the same event");
  await sql`INSERT INTO analyses (article_id, input_revision, origin, relevance, category, title_zh, summary_zh, score, selected)
            VALUES (${other}, 1, 'rule', 'pass', 'ai-models', '同一事件的另一篇报道', '摘要', 80, false)`;
  await publishArticle(other, { now: new Date("2019-03-04T13:00:00Z") });
  const talk = await article(TALK, "talk", "Forum thread about the event");

  const [story] = await sql<{ id: number }[]>`INSERT INTO stories (public_id, title) VALUES (${randomUUID()}, 'Event') RETURNING id`;
  const [fact] = await sql<{ id: number }[]>`INSERT INTO facts (public_id, story_id, title) VALUES (${`ctx-${T}`}, ${story!.id}, 'Event') RETURNING id`;
  await sql`INSERT INTO fact_articles (fact_id, article_id, role) VALUES (${fact!.id}, ${lead}, 'primary'), (${fact!.id}, ${other}, 'report')`;
  await sql`UPDATE publications SET fact_id = ${fact!.id}, story_id = ${story!.id} WHERE article_id IN (${lead}, ${other})`;
  await sql`INSERT INTO story_signals (story_id, article_id, participant_key, source_id, kind, observed_at)
            VALUES (${story!.id}, ${talk}, ${`source:${TALK}`}, ${TALK}, 'signal', '2019-03-04T15:00:00Z')`;
  await sql`INSERT INTO settings (key, value) VALUES (${`discussion.hn.${lead}`}, ${sql.json({
    checkedAt: new Date().toISOString(),
    hn: { id: 42, title: "Lead report", url: "https://news.ycombinator.com/item?id=42", points: 120, commentCount: 33, comments: [{ author: "alice", text: "Useful context from the comments." }] },
  })})`;

  const entry = { itemId: lead, factId: null, storyPublicId: null, title: "头条标题", summary: "头条摘要", sourceName: "Context news", sourceUrl: "https://example.com", sourceId: NEWS, firstParty: true, role: "primary", score: 90, publishedAt: "2019-03-04T12:00:00.000Z", sources: 2 };
  await sql`INSERT INTO reports (kind, key, window_start, window_end, content, origin, generated_at)
    VALUES ('daily', ${KEY}, '2019-03-04T00:00:00Z', '2019-03-05T00:00:00Z', ${sql.json({
      date: KEY, lead: { title: "头条标题", leadParagraph: "头条摘要" }, leadItemId: lead, highlights: [],
      sections: [{ label: "模型", items: [entry] }], flashes: [], windowStart: "2019-03-04T00:00:00Z", windowEnd: "2019-03-05T00:00:00Z",
    })}, 'model', now())`;
});

after(async () => {
  await stopBoss();
  await closeDb();
});

test("a daily entry carries background, discussion posts and stored Hacker News comments", async () => {
  const report = await loadReport("daily", KEY);
  assert.ok(report);
  const item = report!.sections.flatMap((s) => s.items).find((i) => i.itemId === lead);
  assert.ok(item, "lead entry is listed");
  assert.equal(item!.background?.kind, "reports");
  assert.match(item!.background!.text, /Earlier report of the same event|同一事件的另一篇报道/);
  assert.equal(item!.discussion?.participants, 1);
  assert.equal(item!.discussion?.posts?.[0]?.title, "Forum thread about the event");
  assert.equal(item!.discussion?.hackerNews?.commentCount, 33);
  assert.equal(item!.discussion?.hackerNews?.comments[0]?.author, "alice");
});
