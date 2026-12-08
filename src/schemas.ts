import { z } from "zod";

export const pessoaSchema = z.object({
  nome: z.string().trim().min(1, "nome obrigatório"),
  idade: z.number().int().min(0).max(130),
  estudante: z.boolean(),
  pcd: z.boolean(),
  poltrona: z.number().int().positive("poltrona deve ser inteiro positivo"),
});

export const pedidoSchema = z.object({
  eventoId: z.number().int().positive("eventoId inválido"),
  ingressos: z.array(pessoaSchema).min(1, "pedido sem ingressos"),
});

export const createHoldSchema = z.object({
  eventoId: z.number().int().positive("eventoId inválido"),
  ingressos: z.array(pessoaSchema).min(1, "hold exige ao menos um ingresso"),
  ttlMs: z.number().int().positive().max(15 * 60 * 1000).optional(),
});
