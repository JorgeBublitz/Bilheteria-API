import amqplib, { type ConfirmChannel, type ChannelModel } from "amqplib";
import type { OutboxEvent } from "../engine/outbox_queue.ts";

export const EXCHANGE_EVENTS = "bilheteria.events";
export const EXCHANGE_DLX = "bilheteria.dlx";
export const QUEUE_RESERVAS = "bilheteria.reservas";
export const QUEUE_DLQ = "bilheteria.reservas.dlq";

/**
 * Broker real RabbitMQ com ConfirmChannel (Publisher Confirms) (P1.5),
 * Topic Exchange durável e Dead Letter Exchange/Queue.
 */
export class RabbitMQBroker {
  #connection: ChannelModel | null = null;
  #channel: ConfirmChannel | null = null;
  readonly #url: string;

  constructor(url: string) {
    this.#url = url;
  }

  async connect(): Promise<void> {
    if (this.#channel) return;
    this.#connection = await amqplib.connect(this.#url);
    this.#channel = await this.#connection.createConfirmChannel();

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

  /**
   * Publica mensagem persistente e aguarda Publisher Confirm explícito do broker
   * antes de retornar sucesso para a Outbox.
   */
  async publish(event: OutboxEvent): Promise<void> {
    if (!this.#channel) {
      await this.connect();
    }
    const ch = this.#channel!;
    const routingKey =
      event.type === "RESERVA_CONFIRMADA" ? "reserva.confirmada" : "reserva.hold_expirado";

    await new Promise<void>((resolve, reject) => {
      ch.publish(
        EXCHANGE_EVENTS,
        routingKey,
        Buffer.from(JSON.stringify(event)),
        {
          persistent: true,
          contentType: "application/json",
          messageId: event.id,
          timestamp: Date.now(),
        },
        (err) => {
          if (err) reject(err);
          else resolve();
        },
      );
    });
    await ch.waitForConfirms();
  }

  get channel(): ConfirmChannel | null {
    return this.#channel;
  }

  /** Verifica conectividade ativa com o broker RabbitMQ (usado em /health/ready). */
  async ping(): Promise<void> {
    if (!this.#channel) {
      throw new Error("RabbitMQ channel não conectado");
    }
    await this.#channel.checkQueue(QUEUE_RESERVAS);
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
