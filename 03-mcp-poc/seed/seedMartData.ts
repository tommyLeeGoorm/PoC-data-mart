import { config } from "dotenv";
import path from "node:path";
import { getPgPool } from "../src/db.js";

config({ path: path.resolve(process.cwd(), ".env") });

const T0 = "2026-07-01T00:00:00Z";
const T1 = "2026-07-02T00:00:00Z";

export const FACT_PURCHASE = [
  { id: "pl1", user_id: "u1_google", product_id: "lec_seed_1", status: "COMPLETE", amount: 19950, currency: "krw", purchased_at: T0 },
  { id: "pl2", user_id: "u1_google", product_id: "lec_seed_2", status: "COMPLETE", amount: 100, currency: "KRW", purchased_at: T1 },
  { id: "pl3", user_id: "u2_google", product_id: "lec_seed_1", status: "CANCEL", amount: 10, currency: "usd", purchased_at: T1 },
];

export const DIM_PRODUCT = [
  { id: "prod_v2_1", product_code: "lec_seed_1", name: "Credit", service_type: "ide", price: 2, discounted_price: 2, pricing_type: "credit", currency: "usd" },
  { id: "prod_legacy_1", product_code: "lec_seed_2", name: "BASIC", service_type: "ide", price: 10000, discounted_price: 10000, pricing_type: "basic", currency: "krw" },
];

export async function seed(): Promise<void> {
  const pool = getPgPool("poc");
  await pool.query("TRUNCATE mart.fact_purchase, mart.dim_product");

  for (const row of FACT_PURCHASE) {
    await pool.query(
      "INSERT INTO mart.fact_purchase (id, user_id, product_id, status, amount, currency, purchased_at) VALUES ($1, $2, $3, $4, $5, $6, $7)",
      [row.id, row.user_id, row.product_id, row.status, row.amount, row.currency, row.purchased_at]
    );
  }
  for (const row of DIM_PRODUCT) {
    await pool.query(
      "INSERT INTO mart.dim_product (id, product_code, name, service_type, price, discounted_price, pricing_type, currency) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
      [row.id, row.product_code, row.name, row.service_type, row.price, row.discounted_price, row.pricing_type, row.currency]
    );
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  seed()
    .then(() => {
      console.log("seed complete");
      process.exit(0);
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
