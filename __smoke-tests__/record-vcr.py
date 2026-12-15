from hotglue_smoke_test.vcr.tap import VCRTapTestRunner


class Runner(VCRTapTestRunner):
    # tenant_id is the Xero org id, it goes in config and the Xero-Tenant-Id header
    TOKEN_KEYS = [*VCRTapTestRunner.TOKEN_KEYS, "tenant_id"]
    FILTER_HEADERS = [
        *VCRTapTestRunner.FILTER_HEADERS,
        "xero-tenant-id",
        "xero-correlation-id",
        "xero-activity-id",
        "xero-causation-id",
        "xero-message-id",
        "xero-origin-id",
    ]
    PRESERVE_KEYS = {
        # Xero "/Date(...)/" values: the default scrub can't fake this format,
        # so keep them real or the tap fails to parse date-time fields
        "UpdatedDateUTC",
        "CreatedDateUTC",
        "Date",
        "DueDate",
        "FullyPaidOnDate",
        "JournalDate",
        # journals pagination: next request uses offset=<max JournalNumber>
        "JournalNumber",
    }

    def module(self) -> str:
        return "tap_xero"

    def launch(self):
        from tap_xero import TapXero

        TapXero.cli()


if __name__ == "__main__":
    Runner.main()
