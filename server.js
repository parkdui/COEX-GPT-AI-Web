const fs = require("fs");
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");
const dotenv = require("dotenv");
const { OpenAI } = require("openai");
const csv = require("csv-parser");

dotenv.config();

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const openai = new OpenAI({
  apiKey: process.env.OPENAI_API_KEY,
});

let totalTokensUsed = 0;
const vectors = [];
const chunks = [];
const chatHistories = {};
const MAX_HISTORY = 20;
const csvPath = path.join(__dirname, "Data", "event_lists.csv");
const systemPrompt = fs.readFileSync(
  path.join(__dirname, "LLM", "system_prompt.txt"),
  "utf8"
);
const vectorCachePath = path.join(__dirname, "vectors.json");

// ─── Load Embedding Vectors ───────────────────
function loadVectorsFromCache() {
  if (fs.existsSync(vectorCachePath)) {
    const raw = fs.readFileSync(vectorCachePath, "utf8");
    vectors.push(...JSON.parse(raw));
    console.log(`✅ 캐시된 벡터 ${vectors.length}개 로드 완료`);
    return true;
  }
  return false;
}

// ─── Create Embeddings ───────────────────
async function generateEmbeddings() {
  console.log("🧠 Embedding 생성 시작...");
  for (let i = 0; i < chunks.length; i++) {
    const chunk = chunks[i];
    try {
      const res = await openai.embeddings.create({
        model: "text-embedding-3-small",
        input: chunk,
      });
      const embedding = res.data[0].embedding;

      if (res.usage?.total_tokens) {
        totalTokensUsed += res.usage.total_tokens;
        console.log(
          `📦 [임베딩 토큰] ${res.usage.total_tokens}개 (누적 ${totalTokensUsed}개)`
        );
      }

      vectors.push({ chunk, embedding });
      console.log(`✅ [${i + 1}/${chunks.length}] 임베딩 완료`);
    } catch (err) {
      console.error(`❌ [${i + 1}] 임베딩 실패:`, err.message);
    }
  }
  fs.writeFileSync(vectorCachePath, JSON.stringify(vectors));
  console.log(`✅ 모든 임베딩 완료 및 저장. 총 ${vectors.length}개.`);
}

// ─── Cosine Similarity ───────────────────
function cosineSimilarity(vec1, vec2) {
  const dot = vec1.reduce((sum, val, i) => sum + val * vec2[i], 0);
  const mag1 = Math.sqrt(vec1.reduce((sum, val) => sum + val * val, 0));
  const mag2 = Math.sqrt(vec2.reduce((sum, val) => sum + val * val, 0));
  return dot / (mag1 * mag2);
}

// ─── Chunk Retrieval ───────────────────
async function findRelevantChunks(userQuestion, topK = 3) {
  const res = await openai.embeddings.create({
    model: "text-embedding-3-small",
    input: userQuestion,
  });

  const questionVec = res.data[0].embedding;
  if (res.usage?.total_tokens) {
    totalTokensUsed += res.usage.total_tokens;
    console.log(
      `📥 [질문 임베딩 토큰] ${res.usage.total_tokens}개 (누적 ${totalTokensUsed}개)`
    );
  }

  const scored = vectors.map(({ chunk, embedding }) => ({
    chunk,
    score: cosineSimilarity(questionVec, embedding),
  }));

  scored.sort((a, b) => b.score - a.score);
  return scored.slice(0, topK).map((obj) => obj.chunk);
}

// ─── CSV Parsing ───────────────────
function loadChunksFromCSV() {
  return new Promise((resolve) => {
    fs.createReadStream(csvPath)
      .pipe(csv())
      .on("data", (row) => {
        console.log("🔥 CSV row 확인:", row);
        // const textChunk = `전시회명: ${row.["전시회명"]}\n날짜: ${row.date}\n장소: ${row.location}\n산업군: ${row.category}`;
        const textChunk = `월: ${row["월"]}
        날짜: ${row["날짜"]}
        지역: ${row["지역"]}
        전시회명: ${row["전시회명"]}
        장소: ${row["장소"]}
        산업군: ${row["산업군"]}`;
        chunks.push(textChunk);
      })
      .on("end", () => {
        console.log(`✅ CSV 파싱 완료. 총 ${chunks.length}개 chunk 로드됨`);
        console.log(chunks);
        resolve();
      });
  });
}

// ─── WebSocket Handling ───────────────────
function startServer() {
  io.on("connection", (socket) => {
    console.log(`✅ [접속] 유저 연결됨 (socket ID: ${socket.id})`);
    chatHistories[socket.id] = [];

    socket.on("message", async (msg) => {
      console.log(`📝 [입력] ${socket.id} → "${msg}"`);

      const relevantChunks = await findRelevantChunks(msg, 3);
      const contextText = relevantChunks
        .map((chunk) => "행사 정보:\n" + chunk)
        .join("\n\n");
      // .map((chunk) => {
      //   const lines = chunk.split("\n");
      //   return `${lines[0]} | ${lines[1]}`; // 제목 | 날짜
      // })
      // .join("\n");
      console.log(`[맥락 텍스트]: ${contextText}`);

      const messages = [
        { role: "system", content: systemPrompt },
        ...chatHistories[socket.id],
        {
          role: "user",
          content: `다음 행사 목록을 참고해서 사용자 질문에 답하세요.\n\n${contextText}\n\n질문: ${msg}`,
        },
      ];
      console.log("💬 [GPT 전달 messages]");
      messages.forEach((m, i) => {
        console.log(`\n#${i + 1} (${m.role})\n${m.content}`);
      });
      //   console.log(`[GPT Input]: ${messages}`);
      //   console.log(messages.content);

      try {
        const completion = await openai.chat.completions.create({
          model: "gpt-3.5-turbo",
          messages,
        });

        const reply = completion.choices[0].message.content;
        const usage = completion.usage;

        chatHistories[socket.id].push({ role: "user", content: msg });
        chatHistories[socket.id].push({ role: "assistant", content: reply });

        if (chatHistories[socket.id].length > MAX_HISTORY) {
          chatHistories[socket.id] = chatHistories[socket.id].slice(
            -MAX_HISTORY
          );
        }

        totalTokensUsed += usage.total_tokens;
        console.log(`🤖 [응답] GPT → "${reply}"`);
        console.log(
          `📊 [GPT 토큰 사용량] Input: ${usage.prompt_tokens}, Output: ${usage.completion_tokens}, Sum: ${usage.total_tokens}`
        );
        console.log(`🧮 [총 누적 토큰] 현재까지 ${totalTokensUsed}개 사용`);

        socket.emit("reply", reply);
      } catch (err) {
        console.error("❌ [오류] OpenAI 응답 실패:", err.message);
        socket.emit("reply", "⚠️ 에러가 발생했습니다.");
      }
    });

    socket.on("disconnect", () => {
      console.log(`❎ [종료] 유저 연결 해제 (socket ID: ${socket.id})`);
    });
  });

  const PORT = process.env.PORT || 3000;
  server.listen(PORT, () => {
    console.log(`🚀 서버 실행 중: http://localhost:${PORT}`);
  });
}

// ─── App Static Path ───────────────────
app.use(express.static(path.join(__dirname, "public")));

// ─── Main ───────────────────
(async () => {
  const cacheLoaded = loadVectorsFromCache();
  if (!cacheLoaded) {
    await loadChunksFromCSV();
    await generateEmbeddings();
  }
  startServer();
})();
