import amqp, { type ConfirmChannel } from "amqplib";
import {
  clientWelcome,
  getInput,
  commandStatus,
  printClientHelp,
  printQuit,
  getMaliciousLog,
} from "../internal/gamelogic/gamelogic.js";
import { type GameLog } from "../internal/gamelogic/logs.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { commandSpawn } from "../internal/gamelogic/spawn.js";
import { commandMove } from "../internal/gamelogic/move.js";
import { SimpleQueueType, subscribeJSON } from "../internal/pubsub/consume.js";
import { publishJSON, publishMsgPack } from "../internal/pubsub/publish.js";
import {
  ExchangePerilDirect,
  PauseKey,
  ArmyMovesPrefix,
  ExchangePerilTopic,
  WarRecognitionsPrefix,
  GameLogSlug,
} from "../internal/routing/routing.js";
import { handlerPause, handlerMove, handlerWar } from "./handlers.js";

async function main() {
  const rabbitConnString = "amqp://guest:guest@localhost:5672/";
  const conn = await amqp.connect(rabbitConnString);
  console.log("Peril game client connected to RabbitMQ!");

  ["SIGINT", "SIGTERM"].forEach((signal) =>
    process.on(signal, async () => {
      try {
        await conn.close();
        console.log("RabbitMQ connection closed.");
      } catch (err) {
        console.error("Error closing RabbitMQ connection:", err);
      } finally {
        process.exit(0);
      }
    })
  );

  const username = await clientWelcome();
  const gs = new GameState(username);
  const publishCh = await conn.createConfirmChannel();

  await subscribeJSON(
    conn,
    ExchangePerilTopic,
    `${ArmyMovesPrefix}.${username}`,
    `${ArmyMovesPrefix}.*`,
    SimpleQueueType.Transient,
    handlerMove(gs, publishCh)
  );

  await subscribeJSON(
    conn,
    ExchangePerilDirect,
    `${PauseKey}.${username}`,
    PauseKey,
    SimpleQueueType.Transient,
    handlerPause(gs)
  );

  await subscribeJSON(
    conn,
    ExchangePerilTopic,
    WarRecognitionsPrefix,
    `${WarRecognitionsPrefix}.*`,
    SimpleQueueType.Durable,
    handlerWar(gs, publishCh)
  );

  while (true) {
    const words = await getInput();
    if (words.length === 0) {
      continue;
    }
    const command = words[0];
    if (command === "move") {
      try {
        const move = commandMove(gs, words);
        publishJSON(
          publishCh,
          ExchangePerilTopic,
          `${ArmyMovesPrefix}.${username}`,
          move
        );
      } catch (err) {
        console.log((err as Error).message);
      }
    } else if (command === "status") {
      commandStatus(gs);
    } else if (command === "spawn") {
      try {
        commandSpawn(gs, words);
      } catch (err) {
        console.log((err as Error).message);
      }
    } else if (command === "help") {
      printClientHelp();
    } else if (command === "quit") {
      printQuit();
      process.exit(0);
    } else if (command === "spam") {
      handleSpam(publishCh, username, words);
      console.log("Spamming not allowed yet!");
    } else {
      console.log("Unknown command");
      continue;
    }
  }
}

export function publishGameLog(
  ch: amqp.ConfirmChannel,
  username: string,
  message: string
): Promise<void> {
  const log: GameLog = {
    currentTime: new Date(),
    message,
    username,
  };

  return publishMsgPack(
    ch,
    ExchangePerilTopic,
    `${GameLogSlug}.${username}`,
    log
  );
}

export function handleSpam(
  ch: amqp.ConfirmChannel,
  username: string,
  words: string[]
) {
  if (words.length < 2) {
    throw new Error("usage: spam <n>");
  }
  const raw = words[1];
  if (!raw) {
    throw new Error("usage: spam <n>");
  }
  const n = parseInt(raw ?? "", 10);
  if (isNaN(n)) {
    throw new Error(`error: ${words[1]} is not a valid number`);
  }
  for (let i = 0; i < n; i++) {
    try {
      publishGameLog(ch, username, getMaliciousLog());
    } catch (err) {
      throw new Error(
        `Failed to publish spam message: ${(err as Error).message}`
      );
    }
  }
  console.log(`Published ${n} malicious logs`);
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});
