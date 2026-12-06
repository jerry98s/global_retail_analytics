"""Check that Spectrum still sees the committed POS object versions."""

from __future__ import annotations

from airflow.operators.bash import BashOperator


def pos_delivery_check(task_id: str, *, after_read: bool = False) -> BashOperator:
    expected = ""
    if after_read:
        expected = """ --expected-run "{{ ti.xcom_pull(task_ids='pin_pos_delivery') }}" """
    return BashOperator(
        task_id=task_id,
        bash_command="""
            set -e
            WORK="$(mktemp -d /tmp/pos_delivery.XXXXXX)"
            trap 'rm -rf "$WORK"' EXIT
            aws s3 cp --only-show-errors \
                "s3://{{ var.value.artifacts_bucket }}/spark/identity_resolution/pos_loyalty.py" \
                "$WORK/pos_loyalty.py"
            python "$WORK/pos_loyalty.py" \
                --sales "{{ var.value.pos_bronze_s3_path }}" \
                --returns "{{ var.value.pos_returns_bronze_s3_path }}" \
                --loyalty "{{ var.value.pos_loyalty_ids_s3_path }}"
        """.rstrip() + expected,
    )
