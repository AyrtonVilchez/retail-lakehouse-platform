
import pandas as pd
from pathlib import Path


def generate_out_of_order_events(output_dir="data/samples/cdc_out_of_order"):
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    events = [
        {
            "customer_id": "CUST004",
            "customer_name": "Ana Garcia",
            "email": "ana.garcia@example.com",
            "city": "Lima",
            "customer_segment": "VIP",
            "operation": "UPDATE",
            "sequence_num": 3,
            "arrival_order": 1
        },
        {
            "customer_id": "CUST004",
            "customer_name": "Ana Garcia",
            "email": "ana.garcia@example.com",
            "city": "Lima",
            "customer_segment": "REGULAR",
            "operation": "INSERT",
            "sequence_num": 1,
            "arrival_order": 2
        },
        {
            "customer_id": "CUST004",
            "customer_name": "Ana Garcia",
            "email": "ana.garcia@example.com",
            "city": "Lima",
            "customer_segment": "PREMIUM",
            "operation": "UPDATE",
            "sequence_num": 2,
            "arrival_order": 3
        }
    ]

    df = pd.DataFrame(events)

    df.to_csv(
        output_path / "customers_cdc_out_of_order.csv",
        index=False
    )

    print(f"Generated events: {len(df)}")
    print(df[[
        "customer_id",
        "operation",
        "customer_segment",
        "sequence_num",
        "arrival_order"
    ]])


if __name__ == "__main__":
    generate_out_of_order_events()
