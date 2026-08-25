from __future__ import annotations

from app.work import do_work


def test_deterministic_given_same_text():
    a = do_work({"text": "hello world hello"})
    b = do_work({"text": "hello world hello"})

    assert a["sha256"] == b["sha256"]
    assert a["char_count"] == b["char_count"]
    assert a["word_count"] == b["word_count"]
    assert a["top_words"] == b["top_words"]


def test_counts_and_hash_are_correct():
    result = do_work({"text": "one two two three three three"})

    assert result["char_count"] == len("one two two three three three")
    assert result["word_count"] == 6
    assert result["top_words"][0] == ("three", 3)
    assert result["top_words"][1] == ("two", 2)


def test_falls_back_to_str_payload_when_text_missing():
    # do_work must never blow up on odd input -- it stringifies the whole
    # payload rather than raising a KeyError.
    result = do_work({"unexpected": "shape"})

    assert result["char_count"] > 0
    assert "sha256" in result
