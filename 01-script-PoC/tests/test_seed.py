from seed.seed_mock_data import seed


def test_seed_creates_expected_documents(mongo_db):
    seed()

    assert mongo_db.users.count_documents({}) == 3
    assert mongo_db.purchases.count_documents({}) == 3
    assert mongo_db.enrollments.count_documents({}) == 3
