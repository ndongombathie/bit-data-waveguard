import importlib.util
import pathlib

MODULE_PATH = pathlib.Path(__file__).resolve().parent / "producer.py"
spec = importlib.util.spec_from_file_location("producer_module", MODULE_PATH)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_sender_id_maps_consistently_to_a_partition():
    sender_id = "SN_0042"
    assert module.get_partition(sender_id, num_partitions=3) == module.get_partition(sender_id, num_partitions=3)

test_sender_id_maps_consistently_to_a_partition()