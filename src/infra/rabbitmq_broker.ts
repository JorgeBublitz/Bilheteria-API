import amqplib, { type Channel, type ChannelModel } from "amqplib";
import type { OutboxEvent } from "../engine/outbox_queue.ts";

export const EXCHANGE_EVENTS = "bilheteria.events";
export const EXCHANGE_DLX = "bilheteria.dlx";
export const QUEUE_RESERVAS = "bilheteria.reservas";
export const QUEUE_DLQ = "bilheteria.reservas.dlq";

/**
 * Broker real RabbitMQ com Topic Exchange, fila durável e Dead Letter Exchange/Queue.
 */
export class RabbitMQBroker {
  #connection: ChannelModel | null = null;
  #channel: Channel | null = null;
  readonly #url: string;

  constructor(url: string) {
    this.#url = url;
  }

  async connect(): Promise<void> {
    if (this.#channel) return;
    this.#connection = await amqplib.connect(this.#url);
    this.#channel = await this.#connection.createChannel();

    await this.#channel.assertExchange(EXCHANGE_DLX, "topic", { durable: true });
    await this.#channel.assertQueue(QUEUE_DLQ, { durable: true });
    await this.#channel.bindQueue(QUEUE_DLQ, EXCHANGE_DLX, "#");

    await this.#channel.assertExchange(EXCHANGE_EVENTS, "topic", { durable: true });
    await this.#channel.assertQueue(QUEUE_RESERVAS, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": EXCHANGE_DLX,
        "x-dead-letter-routing-key": "dlq.reservas",
      },
    });
    await this.#channel.bindQueue(QUEUE_RESERVAS, EXCHANGE_EVENTS, "reserva.#");
  }

  async publish(event: OutboxEvent): Promise<void> {
    if (!this.#channel) {
      await this.connect();
    }
    const routingKey =
      event.type === "RESERVA_CONFIRMADA" ? "reserva.confirmada" : "reserva.hold_expirado";
    const ok = this.#channel!.publish(
      EXCHANGE_EVENTS,
      routingKey,
      Buffer.from(JSON.stringify(event)),
      {
        persistent: true,
        contentType: "application/json",
        messageId: event.id,
        timestamp: Date.now(),
      },
    );
    if (!ok) {
      await new Promise<void>((resolve) => this.#channel!.once("drain", resolve));
    }
  }

  get channel(): Channel | null {
    return this.#channel;
  }

  async close(): Promise<void> {
    if (this.#channel) {
      await this.#channel.close();
      this.#channel = null;
    }
    if (this.#connection) {
      await this.#connection.close();
      this.#connection = null;
    }
  }
}
