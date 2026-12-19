"""Legacy v2 record contract and safe candidate entry point."""

from typing import Any, Dict, Optional


def build_congress_gov_url(congress: int, bill_type: str, bill_number: str) -> str:
    """Generates a stable deep link to Congress.gov for the plain text of a bill."""
    if not bill_type or not bill_number:
        return ""

    bt = bill_type.lower().replace(".", "").replace(" ", "")
    type_map = {
        "hr": "house-bill",
        "s": "senate-bill",
        "hjres": "house-joint-resolution",
        "sjres": "senate-joint-resolution",
        "hconres": "house-concurrent-resolution",
        "sconres": "senate-concurrent-resolution",
        "hres": "house-resolution",
        "sres": "senate-resolution",
    }

    mapped_type = type_map.get(bt)
    if mapped_type:
        return f"https://www.congress.gov/bill/{congress}th-congress/{mapped_type}/{bill_number}/text?format=txt"
    return ""


def make_vote_record(
    *,
    chamber: str,
    congress: int,
    session: int,
    roll_call_number: int,
    date: str,
    question: str,
    result: str,
    vote_description: str,
    bill_type: str,
    bill_number: str,
    source_url: Optional[str],
    member_votes: Dict[str, str],
    totals: Dict[str, int],
    extra_details: Dict[str, str],
    ai_summary: Optional[str] = None,
) -> Dict[str, Any]:

    bill_text_url = build_congress_gov_url(congress, bill_type, bill_number)

    return {
        "id": f"{congress}-{session}-{chamber[0]}-{roll_call_number}",
        "chamber": chamber,
        "congress": congress,
        "session": session,
        "roll_call_number": roll_call_number,
        "date": date,
        "question": question,
        "required_votes": extra_details.get("required_votes", "1/2"),
        "result": result,
        "vote_description": vote_description,
        "vote_type": extra_details.get("vote_type", ""),
        "bill": {
            "congress": congress,
            "type": bill_type,
            "number": bill_number,
            "text_url": bill_text_url,
            "ai_summary": ai_summary or "Summary pending.",
        },
        "amendment": {
            "number": extra_details.get("amendment_number", ""),
            "purpose": extra_details.get("amendment_purpose", ""),
        },
        "tie_breaker": {
            "by_whom": extra_details.get("tie_breaker_by_whom", ""),
            "vote": extra_details.get("tie_breaker_vote", ""),
        },
        "totals": {
            "yeas": totals.get("yeas", 0),
            "nays": totals.get("nays", 0),
            "present": totals.get("present", 0),
            "not_voting": totals.get("not_voting", 0),
        },
        "member_votes": member_votes,
        "source_url": source_url,
    }


# -----------------------------------------------------------------------------

if __name__ == "__main__":
    from congress_release import main

    main()
