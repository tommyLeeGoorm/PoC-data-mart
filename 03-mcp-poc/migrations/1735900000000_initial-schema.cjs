exports.up = (pgm) => {
  pgm.createSchema("mart", { ifNotExists: true });

  pgm.createTable(
    { schema: "mart", name: "fact_purchase" },
    {
      id: { type: "text", primaryKey: true },
      user_id: { type: "text", notNull: true },
      product_id: { type: "text", notNull: true },
      status: { type: "text", notNull: true },
      amount: { type: "numeric", notNull: true },
      currency: { type: "text" },
      purchased_at: { type: "timestamptz", notNull: true },
    }
  );
  pgm.createIndex({ schema: "mart", name: "fact_purchase" }, "user_id", {
    name: "ix_fact_purchase_user_id",
  });

  pgm.createTable(
    { schema: "mart", name: "dim_product" },
    {
      id: { type: "text", primaryKey: true },
      product_code: { type: "text", notNull: true },
      name: { type: "text" },
      service_type: { type: "text" },
      price: { type: "numeric" },
      discounted_price: { type: "numeric" },
      pricing_type: { type: "text" },
      currency: { type: "text" },
    }
  );
  pgm.createIndex({ schema: "mart", name: "dim_product" }, "product_code", {
    name: "ix_dim_product_product_code",
  });

  pgm.createTable(
    { schema: "mart", name: "query_audit_log" },
    {
      id: "id",
      user_email: { type: "text", notNull: true },
      role_used: { type: "text", notNull: true },
      sql_text: { type: "text", notNull: true },
      row_count: { type: "integer" },
      status: { type: "text", notNull: true },
      executed_at: {
        type: "timestamptz",
        notNull: true,
        default: pgm.func("now()"),
      },
    }
  );
  pgm.createIndex(
    { schema: "mart", name: "query_audit_log" },
    "user_email",
    { name: "ix_query_audit_log_user_email" }
  );
};

exports.down = (pgm) => {
  pgm.dropTable({ schema: "mart", name: "query_audit_log" });
  pgm.dropTable({ schema: "mart", name: "dim_product" });
  pgm.dropTable({ schema: "mart", name: "fact_purchase" });
  pgm.dropSchema("mart", { cascade: true });
};
