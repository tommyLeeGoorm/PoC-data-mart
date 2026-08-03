from seed.seed_real_schema_data import seed


def test_seed_creates_expected_documents(mongo_db):
    seed()

    assert mongo_db.pay_logs.count_documents({}) == 3
    assert mongo_db.products.count_documents({}) == 2


def test_seed_products_has_legacy_and_v2_shapes(mongo_db):
    seed()

    v2_doc = mongo_db.products.find_one({"_id": "prod_v2_1"})
    legacy_doc = mongo_db.products.find_one({"_id": "prod_legacy_1"})
    assert v2_doc["id"] == "lec_seed_1"
    assert legacy_doc["product_id"] == "lec_seed_2"
    assert "id" not in legacy_doc
