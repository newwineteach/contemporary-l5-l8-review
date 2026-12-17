export class ClassroomRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sessions = new Map(); // ws -> { role, name, id }
    this.roomState = {
      followTeacher: true,
      stage: 1,
      s1Filter: "all",
      s1Index: 0,
      s2Lesson: "L5",
      s3Filter: "all",
      s4Lesson: "L5",
      s6Index: 0,
      submissions: {} // key: `${studentId}_${itemKey}` -> { studentName, itemKey, label, type, text, image, ts }
    };
    this.loaded = false;
  }

  async ensureLoaded() {
    if (this.loaded) return;
    const saved = await this.state.storage.get("roomState");
    if (saved) {
      this.roomState = { ...this.roomState, ...saved };
    }
    this.loaded = true;
  }

  async saveRoomState() {
    // Keep only latest 120 submissions to stay well within storage limits
    const entries = Object.entries(this.roomState.submissions || {});
    if (entries.length > 120) {
      entries.sort((a, b) => (b[1].ts || 0) - (a[1].ts || 0));
      this.roomState.submissions = Object.fromEntries(entries.slice(0, 120));
    }
    await this.state.storage.put("roomState", this.roomState);
  }

  getRoster() {
    const students = [];
    let teacherCount = 0;
    for (const info of this.sessions.values()) {
      if (info.role === "teacher") teacherCount++;
      else students.push({ id: info.id, name: info.name });
    }
    return { teacherCount, students };
  }

  broadcast(payload, filterRole = null) {
    const msg = JSON.stringify(payload);
    for (const [ws, info] of this.sessions.entries()) {
      if (filterRole && info.role !== filterRole) continue;
      try {
        ws.send(msg);
      } catch (_) {
        this.sessions.delete(ws);
      }
    }
  }

  async fetch(request) {
    await this.ensureLoaded();

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response(JSON.stringify({ ok: true, roster: this.getRoster() }), {
        headers: { "content-type": "application/json" }
      });
    }

    const url = new URL(request.url);
    const role = url.searchParams.get("role") === "teacher" ? "teacher" : "student";
    const name = (url.searchParams.get("name") || (role === "teacher" ? "老師" : "同學")).slice(0, 24);
    const id = (url.searchParams.get("uid") || crypto.randomUUID()).slice(0, 40);

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();

    this.sessions.set(server, { role, name, id });

    // Send initial state
    server.send(JSON.stringify({
      type: "init",
      roomState: {
        ...this.roomState,
        submissions: role === "teacher" ? this.roomState.submissions : {}
      },
      roster: this.getRoster()
    }));

    this.broadcast({ type: "roster", roster: this.getRoster() });

    server.addEventListener("message", async (evt) => {
      let data;
      try {
        data = JSON.parse(evt.data);
      } catch {
        return;
      }
      const info = this.sessions.get(server);
      if (!info) return;

      if (data.type === "teacher_sync" && info.role === "teacher") {
        const allowed = ["followTeacher", "stage", "s1Filter", "s1Index", "s2Lesson", "s3Filter", "s4Lesson", "s6Index"];
        for (const k of allowed) {
          if (data[k] !== undefined) this.roomState[k] = data[k];
        }
        await this.saveRoomState();
        this.broadcast({
          type: "sync",
          roomState: {
            followTeacher: this.roomState.followTeacher,
            stage: this.roomState.stage,
            s1Filter: this.roomState.s1Filter,
            s1Index: this.roomState.s1Index,
            s2Lesson: this.roomState.s2Lesson,
            s3Filter: this.roomState.s3Filter,
            s4Lesson: this.roomState.s4Lesson,
            s6Index: this.roomState.s6Index
          }
        }, "student");
      } else if (data.type === "submit_work") {
        const itemKey = String(data.itemKey || "general").slice(0, 40);
        const subKey = `${info.id}_${itemKey}`;
        const sub = {
          studentId: info.id,
          studentName: info.name,
          itemKey,
          label: String(data.label || "").slice(0, 80),
          kind: String(data.kind || "text").slice(0, 20),
          text: String(data.text || "").slice(0, 500),
          image: typeof data.image === "string" && data.image.startsWith("data:image/") && data.image.length < 180000 ? data.image : "",
          ts: Date.now()
        };
        this.roomState.submissions[subKey] = sub;
        await this.saveRoomState();
        this.broadcast({ type: "submission", subKey, sub }, "teacher");
        server.send(JSON.stringify({ type: "submit_ack", itemKey, ts: sub.ts }));
      } else if (data.type === "clear_submissions" && info.role === "teacher") {
        this.roomState.submissions = {};
        await this.saveRoomState();
        this.broadcast({ type: "submissions_cleared" }, "teacher");
      } else if (data.type === "ping") {
        server.send(JSON.stringify({ type: "pong" }));
      }
    });

    const cleanup = () => {
      this.sessions.delete(server);
      this.broadcast({ type: "roster", roster: this.getRoster() });
    };
    server.addEventListener("close", cleanup);
    server.addEventListener("error", cleanup);

    return new Response(null, { status: 101, webSocket: client });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/api/room/create" && request.method === "POST") {
      const code = String(Math.floor(1000 + Math.random() * 9000));
      return new Response(JSON.stringify({ code }), {
        headers: { "content-type": "application/json" }
      });
    }

    if (url.pathname.startsWith("/api/room/")) {
      const parts = url.pathname.split("/").filter(Boolean); // ["api", "room", "<code>", ...]
      const code = (parts[2] || "").replace(/[^A-Za-z0-9_-]/g, "").slice(0, 12);
      if (!code) {
        return new Response("Missing room code", { status: 400 });
      }
      const id = env.ROOMS.idFromName(`room_${code}`);
      const stub = env.ROOMS.get(id);
      return stub.fetch(request);
    }

    return env.ASSETS.fetch(request);
  }
};
