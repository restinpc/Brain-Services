"""Descending ReverseStore provider dates must reuse the existing chronological prefix."""
import pickle
import unittest
from datetime import timedelta
from test_model80_batch_prefix import module,fixture,Counted

class Model80BatchTraversalTest(unittest.TestCase):
    def test_reverse_provider_dates_keep_exact_outputs_and_chronological_work(self):
        rows,index,base=fixture();dates=[base+timedelta(hours=h) for h in range(500,524)]
        ascending=module();Counted.visits=0
        ascending['batch_model']([],rows,dates,type=2,var=7,dataset_index=index)
        ascending_visits=Counted.visits
        reverse_dates=dates[::-1]+[dates[-3]]
        candidate=module();original=candidate['_compute_all_slots_for_date']
        expected={dt:original(rows,dt,index) for dt in reverse_dates}
        Counted.visits=0
        for typ in range(5):
            for var in range(8):
                result=candidate['batch_model']([],rows,reverse_dates,type=typ,var=var,dataset_index=index)
                self.assertEqual(pickle.dumps(result,protocol=5),pickle.dumps({dt:expected[dt][typ,var] for dt in reverse_dates},protocol=5))
        reverse_visits=Counted.visits
        print(dict(ascending_visits=ascending_visits,reverse_visits=reverse_visits),flush=True)
        # The duplicate control date can add its bounded tail, not replay history.
        self.assertLessEqual(reverse_visits,ascending_visits*1.10,
                             'descending provider sequence repeatedly scans full history')

if __name__=='__main__':unittest.main()
