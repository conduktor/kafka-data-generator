// protoc --include_imports --descriptor_set_out=orders.pb orders.proto
/*
syntax = "proto3";
package shop;
import "google/protobuf/timestamp.proto";
message Order {
  int64 order_id = 1;
  enum State { PENDING = 0; SENT = 1; }
  State state = 2;
  message Item { bytes sku = 1; uint32 quantity = 2; }
  repeated Item items = 3;
  map<string, int32> counts = 4;
  oneof contact { string email = 5; uint64 phone = 6; }
  optional string note = 7;
  google.protobuf.Timestamp created_at = 8;
}
*/
pub const DESCRIPTOR_BASE64: &str = concat!(
    "Cv8BCh9nb29nbGUvcHJvdG9idWYvdGltZXN0YW1wLnByb3RvEg9nb29nbGUucHJvdG9idWYiOwoJVGltZXN0YW1w",
    "EhgKB3NlY29uZHMYASABKANSB3NlY29uZHMSFAoFbmFub3MYAiABKAVSBW5hbm9zQoUBChNjb20uZ29vZ2xlLnBy",
    "b3RvYnVmQg5UaW1lc3RhbXBQcm90b1ABWjJnb29nbGUuZ29sYW5nLm9yZy9wcm90b2J1Zi90eXBlcy9rbm93bi90",
    "aW1lc3RhbXBwYvgBAaICA0dQQqoCHkdvb2dsZS5Qcm90b2J1Zi5XZWxsS25vd25UeXBlc2IGcHJvdG8zCo0ECgxv",
    "cmRlcnMucHJvdG8SBHNob3AaH2dvb2dsZS9wcm90b2J1Zi90aW1lc3RhbXAucHJvdG8izQMKBU9yZGVyEhkKCG9y",
    "ZGVyX2lkGAEgASgDUgdvcmRlcklkEicKBXN0YXRlGAIgASgOMhEuc2hvcC5PcmRlci5TdGF0ZVIFc3RhdGUSJgoF",
    "aXRlbXMYAyADKAsyEC5zaG9wLk9yZGVyLkl0ZW1SBWl0ZW1zEi8KBmNvdW50cxgEIAMoCzIXLnNob3AuT3JkZXIu",
    "Q291bnRzRW50cnlSBmNvdW50cxIWCgVlbWFpbBgFIAEoCUgAUgVlbWFpbBIWCgVwaG9uZRgGIAEoBEgAUgVwaG9u",
    "ZRIXCgRub3RlGAcgASgJSAFSBG5vdGWIAQESOQoKY3JlYXRlZF9hdBgIIAEoCzIaLmdvb2dsZS5wcm90b2J1Zi5U",
    "aW1lc3RhbXBSCWNyZWF0ZWRBdBo0CgRJdGVtEhAKA3NrdRgBIAEoDFIDc2t1EhoKCHF1YW50aXR5GAIgASgNUghx",
    "dWFudGl0eRo5CgtDb3VudHNFbnRyeRIQCgNrZXkYASABKAlSA2tleRIUCgV2YWx1ZRgCIAEoBVIFdmFsdWU6AjgB",
    "Ih4KBVN0YXRlEgsKB1BFTkRJTkcQABIICgRTRU5UEAFCCQoHY29udGFjdEIHCgVfbm90ZWIGcHJvdG8z",
);
