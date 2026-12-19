import unittest
from pathlib import Path
from detail_comparison import compare, xml_vote, api_member_rows
from authenticated import clerk_index

class FakeCapture:
    def __init__(self,pages):self.pages=iter(pages)
    def api(self,*args):return next(self.pages)
    def get(self,*args):return next(self.pages)

class DetailTests(unittest.TestCase):
    def test_nested_members_pagination(self):
        capture=FakeCapture([{'houseRollCallVoteMemberVotes':{'results':[{'bioguideId':'A000001'}]},'pagination':{'next':'ignored','count':2}},{'houseRollCallVoteMemberVotes':{'results':[{'bioguideId':'B000002'}]},'pagination':{'count':2}}])
        self.assertEqual(api_member_rows(capture,'x'),([{'bioguideId':'A000001'},{'bioguideId':'B000002'}],True))
    def test_clerk_pagination(self):
        first=b'<div>1 - 1 of 2 Results</div><a href="/Votes/2023002" aria-label="Roll number, 2">2</a>'
        second=b'<div>2 - 2 of 2 Results</div><a href="/Votes/2023001" aria-label="Roll number, 1">1</a>'
        self.assertEqual(clerk_index(FakeCapture([first,second]),118,1),({1,2},True,2))
    def test_overall_totals_not_party_subtotal(self):
        root=b'<rollcall-vote><vote-metadata><congress>118</congress><session>1st</session><rollcall-num>1</rollcall-num><vote-question>Question</vote-question><action-date>3-Jan-2023</action-date><action-time>12:00 PM</action-time><vote-totals><totals-by-party><party>Republican</party><yea-total>2</yea-total></totals-by-party><totals-by-vote><yea-total>3</yea-total></totals-by-vote></vote-totals></vote-metadata></rollcall-vote>'
        record,_=xml_vote(root);self.assertEqual(record['totals']['yea'],3);self.assertEqual(record['party_totals']['republican']['yea'],2)

if __name__=='__main__':unittest.main()
