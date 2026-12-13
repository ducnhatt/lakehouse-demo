"""Small deterministic fixtures for benchmark metric correctness."""
import json
import tempfile
import unittest
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmark_metrics import analyse, classify_sql, size_bytes, summarize_samples


def task(stage, ident, index, rows, success=True, attempt=0):
    return {
        "Event":"SparkListenerTaskEnd","Stage ID":stage,"Stage Attempt ID":attempt,
        "Task Info":{"Task ID":ident,"Index":index,"Attempt":0,"Executor ID":str(index+1),
                     "Host":"worker","Launch Time":1100,"Finish Time":1200+ident},
        "Task End Reason":{"Reason":"Success" if success else "ExceptionFailure"},
        "Task Metrics":{"Executor CPU Time":2000000,"JVM GC Time":3,
                        "Disk Bytes Spilled":7,"Memory Bytes Spilled":9,
                        "Output Metrics":{"Records Written":rows,"Bytes Written":rows*10}},
    }


def stage_events(stage, execution, attempt=0, failed=False):
    info={"Stage ID":stage,"Stage Attempt ID":attempt,"Stage Name":"write",
          "Number of Tasks":2,"Submission Time":1050,"Completion Time":1500}
    if failed: info["Failure Reason"]="failed"
    return [
        {"Event":"SparkListenerJobStart","Job ID":stage*10+attempt,
         "Properties":{"spark.sql.execution.id":str(execution)},"Stage Infos":[info]},
        {"Event":"SparkListenerStageSubmitted","Stage Info":info},
        {"Event":"SparkListenerStageCompleted","Stage Info":info},
    ]


class MetricsTests(unittest.TestCase):
    def fixture(self, extra):
        data=[
            {"Event":"SparkListenerApplicationStart","App ID":"app-test","App Name":"bench-test","Timestamp":1000},
            {"Event":"x.SparkListenerSQLExecutionStart","executionId":1,"time":1000,"description":"create",
             "physicalPlanDescription":"AppendData IcebergWrite(table=bronze_benchmark_123.sale_order, format=PARQUET)"},
            {"Event":"x.SparkListenerSQLExecutionStart","executionId":2,"time":1000,"description":"append",
             "physicalPlanDescription":"AppendData IcebergWrite(table=iceberg.observability.pipeline_batch_metrics, format=PARQUET)"},
            *extra,
            {"Event":"SparkListenerApplicationEnd","Timestamp":2000},
        ]
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"events"
            path.write_text("\n".join(json.dumps(x) for x in data))
            return analyse([path])

    def test_writer_count_excludes_metrics_and_speculative_duplicates(self):
        r=self.fixture(stage_events(1,1)+stage_events(2,2)+[
            task(1,1,0,60),task(1,2,0,60),task(1,3,1,40),task(2,4,0,1)])
        self.assertEqual(r["bronze_write"]["tasks_with_output"],2)
        self.assertEqual(r["bronze_write"]["records_written"],100)
        self.assertEqual(r["bronze_write"]["max_task_record_share"],0.6)

    def test_failed_stage_not_counted_as_final_write(self):
        r=self.fixture(stage_events(1,1,failed=True)+[task(1,1,0,100)]+
                       stage_events(1,1,attempt=1)+[task(1,2,0,100,attempt=1)])
        self.assertEqual(r["bronze_write"]["records_written"],100)
        self.assertEqual(r["bronze_write"]["tasks_with_output"],1)

    def test_no_output_is_unknown_not_zero(self):
        r=self.fixture(stage_events(1,1)+[task(1,1,0,0)])
        self.assertIsNone(r["bronze_write"]["tasks_with_output"])

    def test_cpu_nanoseconds_to_ms(self):
        r=self.fixture(stage_events(1,1)+[task(1,1,0,100)])
        self.assertEqual(r["tasks"][0]["executor_cpu_ms"],2)
        self.assertEqual(r["stages"][0]["disk_spill_bytes_all_attempts"],7)

    def test_peak_is_simultaneous_sum_not_sum_of_peaks(self):
        samples=[]
        for time,a,b in [(1100,100,20),(1200,30,80)]:
            samples.append({"capture_started_ms":time,"docker_stats":[
                {"Name":"A","MemUsage":f"{a}MiB / 1GiB","CPUPerc":"20%"},
                {"Name":"B","MemUsage":f"{b}MiB / 1GiB","CPUPerc":"10%"}]})
        r=summarize_samples(samples,{"id":"app-test","start_ms":1000,"end_ms":2000})
        self.assertEqual(r["system_ram_peak_mib"],120)
        self.assertEqual(r["sum_individual_ram_peaks_mib"],180)
        self.assertIsNone(r["cache_ram_peak_mib"])

    def test_cache_requires_matching_application_and_successful_endpoint(self):
        samples=[
            {"capture_started_ms":1100,"spark":{"app_id":"app-other","storage_ok":True,"rdds":[{"memoryUsed":999}]}},
            {"capture_started_ms":1200,"spark":{"app_id":"app-test","storage_ok":True,"rdds":[{"memoryUsed":1048576,"diskUsed":2097152,"numCachedPartitions":2}]}},
        ]
        r=summarize_samples(samples,{"id":"app-test","start_ms":1000,"end_ms":2000})
        self.assertEqual(r["cache_ram_peak_mib"],1)
        self.assertEqual(r["cache_disk_peak_mib"],2)

    def test_units(self):
        self.assertEqual(size_bytes("1GiB"),1024**3)
        self.assertEqual(size_bytes("1GB"),10**9)
        self.assertIsNone(size_bytes("unknown"))

    def test_catalog_optional_and_quarantine_separate(self):
        for table in ("bronze.sale_order","iceberg.bronze.sale_order","bronze_benchmark_123.sale_order"):
            self.assertEqual(classify_sql({"plan":f"IcebergWrite(table={table}, format=PARQUET)"}),"bronze_write")
        self.assertEqual(classify_sql({"plan":"IcebergWrite(table=quarantine.bronze_dead_letter, format=PARQUET)"}),"quarantine_write")


if __name__=="__main__": unittest.main()
