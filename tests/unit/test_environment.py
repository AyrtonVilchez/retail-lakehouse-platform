from faker import Faker

def test_faker_generates_customer():

    fake = Faker()

    customer_name = fake.name()

    assert customer_name is not None
    assert len(customer_name) > 0
