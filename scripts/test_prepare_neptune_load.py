# SPDX-License-Identifier: MIT
import csv
import gzip
import json
from pathlib import Path
import runpy
import tempfile
import unittest

prepare = runpy.run_path(str(Path(__file__).with_name('prepare-neptune-load.py')))['prepare']
NS = 'sol_n2_'


def vid(char):
    return NS + char*64


def node(char, label, **properties):
    return {'kind':'vertex', 'id':vid(char), 'label':NS+label, 'properties':{
        NS+'node_id':[['String',vid(char)]], NS+'namespace':[['String',NS]],
        **{NS+key:values for key,values in properties.items()},
    }}


def export(path, records):
    with gzip.open(path,'wt',encoding='utf-8') as sequence:
        for record in [{'format':'n2-berkeley-export-v1','namespace':NS},*records,
                       {'kind':'complete','vertices':sum(row['kind']=='vertex' for row in records),
                        'edges':sum(row['kind']=='edge' for row in records)}]:
            sequence.write(json.dumps(record,ensure_ascii=False)+'\n')


class PrepareNeptuneLoadTest(unittest.TestCase):
    def test_retains_committed_owners_preserves_sets_and_rebuilds_identical_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root/'source.gz'
            exact = '  λ, "quoted"\r\n;  '
            export(archive,[
                node('a','source_root',node_content=[['String',exact]],
                     write_owner=[['String',vid('b')]],lookup_key=[['String',r'p\;a'],['String','x;y']]),
                node('b','write_operation',write_phase=[['String','committed']]),
                node('c','write_operation',write_phase=[['String','writer']]),
                node('d','control',bulk_revision=[['String','old']]),
                node('e','write_operation',write_phase=[['String','in_progress']]),
                node('f','source_root',write_owner=[['String',vid('e')]])])
            left,right = root/'left',root/'right'
            first, second = prepare(archive,left),prepare(archive,right)
            self.assertEqual(first,second)
            self.assertEqual({'vertex':2,'edge':0},first['records'])
            with (left/'csv'/f'vertex-{NS}source_root.csv').open(encoding='utf-8',newline='') as handle:
                a,b = list(csv.DictReader(handle))
            self.assertEqual(exact,a[f'{NS}node_content:String(single)'])
            self.assertEqual(r'p\;a',a[f'{NS}lookup_key:String(set)'])
            self.assertEqual('x;y',b[f'{NS}lookup_key:String(set)'])
            self.assertEqual(vid('a'),a['~id'])
            self.assertEqual(vid('a'),b['~id'])

    def test_missing_owner_publishes_no_csv_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            export(root/'in.gz',[node('a','source_root',write_owner=[['String',vid('b')]])])
            with self.assertRaisesRegex(ValueError,'Missing historical write owner'):
                prepare(root/'in.gz',root/'out')
            self.assertFalse((root/'out').exists())
