"""The ETFs that can be looked through. The README explains what source_id is for each provider."""

from dataclasses import dataclass


@dataclass(frozen=True)
class EtfSource:
    """Where the composition of an ETF comes from: a provider (`providers/`) and its own name for the ETF."""

    provider: str
    source_id: str


# WKN -> source
ticker_config = {
    "A2AQST": EtfSource("xtrackers", "IE00BZ02LR44"),
    "A2DVB9": EtfSource("iShares", "290846"),  # MSCI World SRI
    "A142N1": EtfSource("iShares", "280510"),  # S&P 500 Information Technology Sector
    "A2JSDC": EtfSource("amundi", "LU1861137484"),  # MSCI Europe SRI Climate Paris Aligned
    "ETF908": EtfSource("amundi", "DE000ETF9082"),  # TecDAX
    "A3DSTC": EtfSource("amundi", "IE0006FM6MI8"),  # S&P World Health Care Screened
    "801498": EtfSource(  # EQQQ Nasdaq-100
        "invesco",
        "https://www.invesco.com/de/de/financial-products/etfs/invesco-eqqq-nasdaq-100-ucits-etf-acc.html#Positionen",
    ),
    "A3DNRY": EtfSource("hanetf", "INQQ-holdings"),
}
