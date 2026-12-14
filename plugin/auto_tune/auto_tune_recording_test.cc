#include <memory>
#include <string>
#include <vector>

#include "plugin/auto_tune/json.h"
#include "plugin/auto_tune/profile.h"
#include "plugin/auto_tune/recording.h"
#include "port/stack_trace.h"
#include "rocksdb/env.h"
#include "rocksdb/write_batch.h"
#include "test_util/testharness.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace auto_tune {

class RecordingTest : public testing::Test {
 protected:
  RecordingTest()
      : fs_(Env::Default()->GetFileSystem()),
        dir_(test::PerThreadDBPath("auto_tune_recording_test")) {
    EXPECT_OK(fs_->CreateDirIfMissing(dir_, IOOptions(), nullptr));
    path_ = dir_ + "/window.rec";
  }

  ~RecordingTest() override {
    fs_->DeleteFile(path_, IOOptions(), nullptr).PermitUncheckedError();
    fs_->DeleteDir(dir_, IOOptions(), nullptr).PermitUncheckedError();
  }

  std::unique_ptr<RecordingWriter> NewWriter(bool values) {
    std::unique_ptr<RecordingWriter> writer;
    EXPECT_OK(RecordingWriter::Create(fs_, path_, values, 42, &writer));
    return writer;
  }

  std::vector<Record> ReadAll(Status* status) {
    std::unique_ptr<RecordingReader> reader;
    *status = RecordingReader::Open(fs_, path_, &reader);
    std::vector<Record> records;
    if (!status->ok()) {
      return records;
    }
    Record record;
    while (reader->Next(&record)) {
      records.push_back(record);
    }
    *status = reader->status();
    return records;
  }

  std::string Contents() {
    std::string data;
    EXPECT_OK(ReadFileToString(fs_.get(), path_, &data));
    return data;
  }

  void Overwrite(const std::string& data) {
    EXPECT_OK(WriteStringToFile(fs_.get(), data, path_, false));
  }

  std::shared_ptr<FileSystem> fs_;
  std::string dir_;
  std::string path_;
};

TEST_F(RecordingTest, EveryRequestReadsBackInOrder) {
  WriteBatch batch;
  ASSERT_OK(batch.Put("b1", "v"));
  ASSERT_OK(batch.Delete("b2"));
  {
    std::unique_ptr<RecordingWriter> writer = NewWriter(true);
    writer->Put(1, 0, "k1", "value1");
    writer->Merge(2, 0, "k2", "m");
    writer->Delete(3, 0, "k3");
    writer->SingleDelete(4, 0, "k4");
    writer->DeleteRange(5, 0, "a", "z");
    writer->Write(6, batch.Data());
    writer->Get(7, 0, "k1", true, 6);
    const uint32_t cfs[] = {0, 0};
    const Slice keys[] = {"x", "y"};
    const bool found[] = {false, true};
    writer->MultiGet(8, 2, cfs, keys, found);
    writer->IteratorNew(9, 5, 0,
                        IteratorFlags::kUpperBound |
                            IteratorFlags::kAutoPrefixMode,
                        Slice(), "k9");
    writer->Seek(10, 5, "k1");
    writer->Next(11, 5);
    writer->Next(12, 5);
    writer->Prev(13, 5);
    writer->SeekForPrev(14, 5, "k5");
    writer->SeekToFirst(15, 5);
    writer->SeekToLast(16, 5);
    writer->IteratorDelete(17, 5);
    ASSERT_OK(writer->Finish());
    ASSERT_EQ(writer->requests(), 17u);
  }
  Status s;
  const std::vector<Record> records = ReadAll(&s);
  ASSERT_OK(s);
  const std::vector<RecordType> types = {
      RecordType::kPut,         RecordType::kMerge,
      RecordType::kDelete,      RecordType::kSingleDelete,
      RecordType::kDeleteRange, RecordType::kWrite,
      RecordType::kGet,         RecordType::kMultiGet,
      RecordType::kIteratorNew, RecordType::kSeek,
      RecordType::kNext,        RecordType::kPrev,
      RecordType::kSeekForPrev, RecordType::kSeekToFirst,
      RecordType::kSeekToLast,  RecordType::kIteratorDelete};
  ASSERT_EQ(records.size(), types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    EXPECT_EQ(records[i].type, types[i]) << i;
  }
  EXPECT_EQ(records[0].key, "k1");
  EXPECT_EQ(records[0].value, "value1");
  EXPECT_EQ(records[0].value_size, 6u);
  EXPECT_EQ(records[4].key, "a");
  EXPECT_EQ(records[4].value, "z");
  EXPECT_EQ(records[5].key, batch.Data());
  EXPECT_TRUE(records[6].found);
  EXPECT_EQ(records[6].value_size, 6u);
  EXPECT_EQ(records[7].keys, std::vector<std::string>({"x", "y"}));
  EXPECT_EQ(records[7].founds, std::vector<uint8_t>({0, 1}));
  EXPECT_EQ(records[8].iterator, 5u);
  EXPECT_EQ(records[8].flags,
            IteratorFlags::kUpperBound | IteratorFlags::kAutoPrefixMode);
  EXPECT_EQ(records[8].value, "k9");
  EXPECT_EQ(records[10].count, 2u);
  EXPECT_EQ(records[10].micros, 11u);
  EXPECT_EQ(records[11].count, 1u);
  EXPECT_EQ(records[15].micros, 17u);
}

TEST_F(RecordingTest, LengthsOnlyKeepsTheValueSize) {
  {
    std::unique_ptr<RecordingWriter> writer = NewWriter(false);
    writer->Put(1, 0, "k", std::string(1000, 'v'));
    ASSERT_OK(writer->Finish());
  }
  std::unique_ptr<RecordingReader> reader;
  ASSERT_OK(RecordingReader::Open(fs_, path_, &reader));
  EXPECT_FALSE(reader->record_values());
  EXPECT_EQ(reader->start_unix_micros(), 42u);
  Record record;
  ASSERT_TRUE(reader->Next(&record));
  EXPECT_EQ(record.value_size, 1000u);
  EXPECT_TRUE(record.value.empty());
  EXPECT_FALSE(reader->Next(&record));
  ASSERT_OK(reader->status());
}

TEST_F(RecordingTest, StepsOnDifferentIteratorsStaySeparate) {
  {
    std::unique_ptr<RecordingWriter> writer = NewWriter(true);
    for (uint64_t id : {1, 1, 1, 2, 1}) {
      writer->Next(id, id);
    }
    ASSERT_OK(writer->Finish());
  }
  Status s;
  const std::vector<Record> records = ReadAll(&s);
  ASSERT_OK(s);
  ASSERT_EQ(records.size(), 3u);
  EXPECT_EQ(records[0].count, 3u);
  EXPECT_EQ(records[1].iterator, 2u);
  EXPECT_EQ(records[2].count, 1u);
}

TEST_F(RecordingTest, ManyBlocksRoundTrip) {
  const uint32_t seed = static_cast<uint32_t>(Env::Default()->NowMicros());
  SCOPED_TRACE("seed=" + std::to_string(seed));
  Random rnd(seed);
  std::vector<std::string> values;
  {
    std::unique_ptr<RecordingWriter> writer = NewWriter(true);
    for (int i = 0; i < 2000; ++i) {
      values.push_back(rnd.RandomString(static_cast<int>(rnd.Uniform(500))));
      writer->Put(static_cast<uint64_t>(i), 0, "key" + std::to_string(i),
                  values.back());
    }
    ASSERT_OK(writer->Finish());
    ASSERT_GT(writer->bytes(), uint64_t{3} * (64 << 10));
  }
  Status s;
  const std::vector<Record> records = ReadAll(&s);
  ASSERT_OK(s);
  ASSERT_EQ(records.size(), values.size());
  for (size_t i = 0; i < values.size(); ++i) {
    ASSERT_EQ(records[i].value, values[i]);
  }
}

TEST_F(RecordingTest, DamageIsDetected) {
  {
    std::unique_ptr<RecordingWriter> writer = NewWriter(true);
    for (int i = 0; i < 100; ++i) {
      writer->Put(1, 0, "key", "value");
    }
    ASSERT_OK(writer->Finish());
  }
  const std::string good = Contents();
  struct Damage {
    const char* name;
    std::string data;
  };
  std::string flipped = good;
  flipped[good.size() / 2] ^= 1;
  std::string header = good;
  header[0] = 'X';
  const Damage cases[] = {
      {"flipped byte", flipped},
      {"cut short", good.substr(0, good.size() - 3)},
      {"bad magic", header},
      {"header only", good.substr(0, 28)},
  };
  for (const Damage& damage : cases) {
    SCOPED_TRACE(damage.name);
    Overwrite(damage.data);
    Status s;
    ReadAll(&s);
    EXPECT_TRUE(s.IsCorruption()) << s.ToString();
  }
}

TEST_F(RecordingTest, ProfileCountsTheWindow) {
  WriteBatch batch;
  ASSERT_OK(batch.Put("b", "123"));
  ASSERT_OK(batch.Merge("b", "4"));
  std::unique_ptr<RecordingWriter> writer = NewWriter(true);
  writer->Put(1000, 0, "k1", "12345");
  writer->Write(2000, batch.Data());
  writer->Get(3000, 0, "k1", true, 5);
  writer->Get(4000, 0, "k2", false, 0);
  writer->Seek(5000, 7, "k1");
  for (int i = 0; i < 9; ++i) {
    writer->Next(5000, 7);
  }
  writer->IteratorDelete(6000, 7);
  ASSERT_OK(writer->Finish());
  const Profile& profile = writer->profile();
  EXPECT_EQ(profile.count(Profile::kPut), 2u);
  EXPECT_EQ(profile.count(Profile::kMerge), 1u);
  EXPECT_EQ(profile.count(Profile::kGet), 2u);
  EXPECT_EQ(profile.count(Profile::kScan), 1u);
  EXPECT_EQ(profile.operations(), 6u);
  EXPECT_EQ(profile.span_micros(), 5000u);
  JsonWriter json;
  profile.WriteJson(&json);
  EXPECT_NE(json.str().find("\"get_found_share\":0.5"), std::string::npos)
      << json.str();
  EXPECT_NE(json.str().find("\"scan_steps_mean\":9"), std::string::npos)
      << json.str();
}

TEST(JsonWriterTest, NestsAndEscapes) {
  JsonWriter json;
  json.BeginObject()
      .Key("a")
      .BeginArray()
      .Uint(1)
      .Double(0.5)
      .Bool(true)
      .Null()
      .EndArray()
      .Key("s")
      .String("q\"\n\x01")
      .Key("o")
      .Raw("{}")
      .EndObject();
  EXPECT_EQ(json.str(),
            "{\"a\":[1,0.5,true,null],\"s\":\"q\\\"\\n\\u0001\",\"o\":{}}");
}

}  // namespace auto_tune
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
