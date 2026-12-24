const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const BINGO_GOAL = 5;

const DEFAULT_SONGS = [
  ["Dancing Queen","ABBA"],["Gimme! Gimme! Gimme!","ABBA"],["Stayin' Alive","Bee Gees"],["Night Fever","Bee Gees"],
  ["I Will Survive","Gloria Gaynor"],["Le Freak","Chic"],["Good Times","Chic"],["September","Earth, Wind & Fire"],
  ["Boogie Wonderland","Earth, Wind & Fire"],["Disco Inferno","The Trammps"],["Y.M.C.A.","Village People"],["Macho Man","Village People"],
  ["Funkytown","Lipps Inc."],["Super Freak","Rick James"],["Play That Funky Music","Wild Cherry"],["Hot Stuff","Donna Summer"],
  ["I Feel Love","Donna Summer"],["Bad Girls","Donna Summer"],["We Are Family","Sister Sledge"],["He's the Greatest Dancer","Sister Sledge"],
  ["Blame It on the Boogie","The Jacksons"],["Shake Your Body","The Jacksons"],["Billie Jean","Michael Jackson"],["Beat It","Michael Jackson"],
  ["Thriller","Michael Jackson"],["Don't Stop 'Til You Get Enough","Michael Jackson"],["Rock with You","Michael Jackson"],["I Wanna Dance with Somebody","Whitney Houston"],
  ["Girls Just Want to Have Fun","Cyndi Lauper"],["Take On Me","a-ha"],["Tainted Love","Soft Cell"],["Sweet Dreams","Eurythmics"],
  ["Blue Monday","New Order"],["Bette Davis Eyes","Kim Carnes"],["Karma Chameleon","Culture Club"],["Wake Me Up Before You Go-Go","Wham!"],
  ["Careless Whisper","George Michael"],["Like a Virgin","Madonna"],["Material Girl","Madonna"],["Into the Groove","Madonna"],
  ["Vogue","Madonna"],["Rhythm Is a Dancer","Snap!"],["What Is Love","Haddaway"],["Pump Up the Jam","Technotronic"],
  ["Show Me Love","Robin S."],["Be My Lover","La Bouche"],["Blue (Da Ba Dee)","Eiffel 65"],["Believe","Cher"],
  ["Music Sounds Better with You","Stardust"],["One More Time","Daft Punk"],["Get Lucky","Daft Punk"],["Around the World","Daft Punk"],
  ["Harder, Better, Faster, Stronger","Daft Punk"],["Can't Get You Out of My Head","Kylie Minogue"],["Murder on the Dancefloor","Sophie Ellis-Bextor"],["Toxic","Britney Spears"],
  ["Hung Up","Madonna"],["Crazy in Love","Beyoncé"],["Single Ladies","Beyoncé"],["Uptown Funk","Mark Ronson ft. Bruno Mars"],
  ["24K Magic","Bruno Mars"],["Treasure","Bruno Mars"],["Can't Stop the Feeling!","Justin Timberlake"],["Happy","Pharrell Williams"],
  ["Blinding Lights","The Weeknd"],["Save Your Tears","The Weeknd"],["Levitating","Dua Lipa"],["Don't Start Now","Dua Lipa"],
  ["Physical","Dua Lipa"],["Flowers","Miley Cyrus"],["As It Was","Harry Styles"],["Watermelon Sugar","Harry Styles"],
  ["About Damn Time","Lizzo"],["Juice","Lizzo"],["Say So","Doja Cat"],["Kiss Me More","Doja Cat"],
  ["I'm Good (Blue)","David Guetta & Bebe Rexha"],["Titanium","David Guetta ft. Sia"],["Levels","Avicii"],["Wake Me Up","Avicii"],
  ["Don't You Worry Child","Swedish House Mafia"],["We Found Love","Rihanna"],["Umbrella","Rihanna"],["Only Girl (In the World)","Rihanna"],
  ["Poker Face","Lady Gaga"],["Bad Romance","Lady Gaga"],["Just Dance","Lady Gaga"],["Firework","Katy Perry"],
  ["Teenage Dream","Katy Perry"],["Call Me Maybe","Carly Rae Jepsen"],["Shake It Off","Taylor Swift"],["Blank Space","Taylor Swift"],
  ["Mr. Brightside","The Killers"],["Seven Nation Army","The White Stripes"],["Valerie","Amy Winehouse"],["Rehab","Amy Winehouse"],
  ["Macarena","Los del Río"],["Cotton Eye Joe","Rednex"],["Major Tom","Peter Schilling"],["99 Luftballons","Nena"]
];

const WIN_LINES = [
  [0,1,2,3,4],[5,6,7,8,9],[10,11,12,13,14],[15,16,17,18,19],[20,21,22,23,24],
  [0,5,10,15,20],[1,6,11,16,21],[2,7,12,17,22],[3,8,13,18,23],[4,9,14,19,24],
  [0,6,12,18,24],[4,8,12,16,20]
];

function checkBingo(marks) {
  return WIN_LINES.some(line => line.every(i => Boolean(marks[i])));
}

function poolSizeFor(count) {
  const n = Math.max(20, Math.min(100, Number(count) || 20));
  if (n <= 50) return 70;
  if (n <= 80) return 80;
  return 100;
}

function makeRoom(pin) {
  return {
    pin,
    hostToken: crypto.randomBytes(12).toString("hex"),
    locked: false,
    gameOver: false,
    participants: 20,
    duration: 60,
    songs: DEFAULT_SONGS.map(([title, artist], i) => ({ id: i + 1, title, artist, played: false })),
    currentSongId: null,
    sheets: {},
    players: {},
    bingoOrder: [],
    lastEvent: null,
    clients: new Set()
  };
}

const rooms = new Map();

function generatePin() {
  let pin = "";
  do {
    pin = String(Math.floor(100000 + Math.random() * 900000));
  } while (rooms.has(pin));
  return pin;
}

function publicRoomState(room) {
  const playersList = Object.values(room.players).map(p => ({
    id: p.id,
    name: p.name,
    sheetNum: p.sheetNum,
    marksCount: p.marks.filter(Boolean).length,
    bingo: p.bingo,
    bingoOrderNum: p.bingoOrderNum || null
  }));
  return {
    pin: room.pin,
    locked: room.locked,
    gameOver: room.gameOver,
    bingoGoal: BINGO_GOAL,
    participants: room.participants,
    duration: room.duration,
    poolSize: Math.min(poolSizeFor(room.participants), room.songs.length),
    songs: room.songs,
    currentSongId: room.currentSongId,
    players: playersList,
    bingoOrder: room.bingoOrder,
    lastEvent: room.lastEvent
  };
}

function send(ws, payload) {
  if (ws.readyState === 1) ws.send(JSON.stringify(payload));
}

function broadcastRoom(room) {
  const base = publicRoomState(room);
  for (const client of room.clients) {
    if (client.role === "player" && client.playerId && room.players[client.playerId]) {
      const p = room.players[client.playerId];
      const sheetIds = room.sheets[p.sheetNum] || [];
      send(client.ws, {
        type: "ROOM_STATE",
        room: base,
        me: {
          id: p.id,
          name: p.name,
          sheetNum: p.sheetNum,
          marks: p.marks,
          bingo: p.bingo,
          sheetSongs: sheetIds.map(id => room.songs.find(s => s.id === id)).filter(Boolean)
        }
      });
    } else {
      send(client.ws, { type: "ROOM_STATE", room: base });
    }
  }
}

const server = http.createServer((req, res) => {
  const urlPath = (req.url || "/").split("?")[0];
  if (urlPath === "/" || urlPath === "/index.html") {
    const filePath = path.join(__dirname, "public", "index.html");
    fs.readFile(filePath, (err, data) => {
      if (err) {
        res.writeHead(500);
        res.end("Error loading UI");
        return;
      }
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(data);
    });
    return;
  }
  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  let boundClient = null;
  let boundRoom = null;

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(String(raw)); } catch { return; }

    if (msg.type === "HOST_CREATE") {
      const pin = generatePin();
      const room = makeRoom(pin);
      rooms.set(pin, room);
      boundRoom = room;
      boundClient = { ws, role: "host", playerId: null };
      room.clients.add(boundClient);
      send(ws, { type: "HOST_CREATED", pin, hostToken: room.hostToken });
      broadcastRoom(room);
      return;
    }

    if (msg.type === "HOST_REJOIN") {
      const room = rooms.get(String(msg.pin || "").trim());
      if (!room || room.hostToken !== msg.hostToken) {
        send(ws, { type: "ERROR", message: "Host-Raum nicht gefunden oder Token ungültig." });
        return;
      }
      boundRoom = room;
      boundClient = { ws, role: "host", playerId: null };
      room.clients.add(boundClient);
      broadcastRoom(room);
      return;
    }

    if (msg.type === "PLAYER_JOIN") {
      const pin = String(msg.pin || "").trim();
      const name = String(msg.name || "").trim().slice(0, 28);
      const room = rooms.get(pin);
      if (!room) {
        send(ws, { type: "ERROR", message: "PIN ungültig. Prüfe den Game-PIN vom Host." });
        return;
      }
      if (!room.locked) {
        send(ws, { type: "ERROR", message: "Der Host hat die Runde noch nicht mit SET gestartet." });
        return;
      }
      if (!name) {
        send(ws, { type: "ERROR", message: "Bitte einen Namen eingeben." });
        return;
      }

      let player = Object.values(room.players).find(p => p.name.toLowerCase() === name.toLowerCase());
      if (!player) {
        const usedSheets = new Set(Object.values(room.players).map(p => p.sheetNum));
        let assigned = 1;
        for (let s = 1; s <= room.participants; s++) {
          if (!usedSheets.has(s)) { assigned = s; break; }
        }
        const id = crypto.randomBytes(6).toString("hex");
        player = {
          id,
          name,
          sheetNum: assigned,
          marks: Array(25).fill(false),
          bingo: false,
          bingoOrderNum: null
        };
        room.players[id] = player;
      }

      boundRoom = room;
      boundClient = { ws, role: "player", playerId: player.id };
      room.clients.add(boundClient);
      broadcastRoom(room);
      return;
    }

    if (!boundRoom || !boundClient) return;

    if (boundClient.role === "host") {
      if (msg.type === "HOST_SET_ROUND") {
        const n = Math.max(20, Math.min(100, Number(msg.participants) || 20));
        const poolSize = Math.min(poolSizeFor(n), boundRoom.songs.length);
        if (poolSize < 25) {
          send(ws, { type: "ERROR", message: "Mindestens 25 Songs benötigt." });
          return;
        }
        boundRoom.participants = n;
        boundRoom.duration = Math.max(15, Math.min(240, Number(msg.duration) || 60));
        boundRoom.sheets = {};
        boundRoom.players = {};
        boundRoom.bingoOrder = [];
        boundRoom.gameOver = false;
        boundRoom.currentSongId = null;
        boundRoom.songs.forEach(s => (s.played = false));

        const pool = boundRoom.songs.slice(0, poolSize);
        for (let s = 1; s <= n; s++) {
          const copy = [...pool];
          for (let i = copy.length - 1; i > 0; i--) {
            const j = Math.floor(Math.random() * (i + 1));
            [copy[i], copy[j]] = [copy[j], copy[i]];
          }
          boundRoom.sheets[s] = copy.slice(0, 25).map(x => x.id);
        }
        boundRoom.locked = true;
        boundRoom.lastEvent = { kind: "SET", text: `Runde gestartet (${n} Sheets, Pool ${poolSize})`, ts: Date.now() };
        broadcastRoom(boundRoom);
      }

      if (msg.type === "HOST_RESET_ROUND") {
        boundRoom.locked = false;
        boundRoom.gameOver = false;
        boundRoom.bingoOrder = [];
        boundRoom.currentSongId = null;
        boundRoom.sheets = {};
        boundRoom.players = {};
        boundRoom.songs.forEach(s => (s.played = false));
        boundRoom.lastEvent = { kind: "RESET", text: "Runde zurückgesetzt", ts: Date.now() };
        broadcastRoom(boundRoom);
      }

      if (msg.type === "HOST_IMPORT_SONGS") {
        const lines = Array.isArray(msg.songs) ? msg.songs : [];
        const clean = lines
          .map((item, i) => ({
            id: i + 1,
            title: String(item.title || `Track ${i + 1}`).trim(),
            artist: String(item.artist || "Artist").trim(),
            played: false
          }))
          .slice(0, 100);
        if (clean.length < 25) {
          send(ws, { type: "ERROR", message: "Mindestens 25 Songs benötigt." });
          return;
        }
        boundRoom.songs = msg.replaceAll ? clean : [...boundRoom.songs, ...clean].slice(0, 100).map((s, i) => ({ ...s, id: i + 1 }));
        boundRoom.locked = false;
        boundRoom.sheets = {};
        boundRoom.currentSongId = null;
        broadcastRoom(boundRoom);
      }

      if (msg.type === "HOST_TOGGLE_SONG") {
        const song = boundRoom.songs.find(s => s.id === Number(msg.songId));
        if (!song) return;
        song.played = !song.played;
        if (song.played) boundRoom.currentSongId = song.id;
        else if (boundRoom.currentSongId === song.id) boundRoom.currentSongId = null;
        broadcastRoom(boundRoom);
      }
    }

    if (boundClient.role === "player" && boundClient.playerId) {
      if (msg.type === "PLAYER_TOGGLE_CELL") {
        if (boundRoom.gameOver) return;
        const player = boundRoom.players[boundClient.playerId];
        const idx = Number(msg.index);
        if (!player || idx < 0 || idx >= 25) return;
        player.marks[idx] = !player.marks[idx];

        if (!player.bingo && checkBingo(player.marks)) {
          player.bingo = true;
          boundRoom.bingoOrder.push({ name: player.name, sheetNum: player.sheetNum });
          const count = boundRoom.bingoOrder.length;
          player.bingoOrderNum = count;
          const isFinal = count >= BINGO_GOAL;
          if (isFinal) boundRoom.gameOver = true;
          boundRoom.lastEvent = {
            kind: isFinal ? "GAME_OVER" : "BINGO",
            playerName: player.name,
            sheetNum: player.sheetNum,
            bingoCount: count,
            isFinal,
            ts: Date.now()
          };
        }
        broadcastRoom(boundRoom);
      }
    }
  });

  ws.on("close", () => {
    if (boundRoom && boundClient) {
      boundRoom.clients.delete(boundClient);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Disco Bingo Live (created by Anton) läuft auf http://localhost:${PORT}`);
});
