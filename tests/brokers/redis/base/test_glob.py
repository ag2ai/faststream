import pytest

from faststream.redis.testing import _redis_glob_matches

pytestmark = [
    pytest.mark.redis(),
    pytest.mark.redis_cluster(),
    pytest.mark.redis_sentinel(),
]


class TestRedisGlob:
    """Redis glob behavior, including the regression reported in issue #3368."""

    @pytest.mark.parametrize(
        ("pattern", "channel", "expected"),
        (
            pytest.param("", "", True, id="empty-pattern-empty-channel"),
            pytest.param("*", "", False, id="star-empty-channel"),
            pytest.param("*", "abc", True, id="star-matches-word"),
            pytest.param("*", "a.b", True, id="star-matches-period"),
            pytest.param("a*", "a", True, id="star-matches-empty-suffix"),
            pytest.param("a*b", "ab", True, id="star-matches-empty-middle"),
            pytest.param("a*b", "axxb", True, id="star-matches-long-middle"),
            pytest.param("a**b", "ab", True, id="repeated-star"),
            pytest.param(
                "*a" * 1000,
                "a" * 1000,
                True,
                id="star-depth-1000",
            ),
            # `?` matches exactly one byte.
            pytest.param("?", "a", True, id="question-matches-one-byte"),
            pytest.param("?", "", False, id="question-rejects-empty"),
            pytest.param("?", "ab", False, id="question-rejects-two-bytes"),
            pytest.param(
                "?",
                "é",
                False,
                id="question-rejects-one-multibyte-character",
            ),
            pytest.param(
                "??",
                "é",
                True,
                id="two-questions-match-multibyte-character",
            ),
            pytest.param("?*", "", False, id="question-star-rejects-empty"),
            # Character classes.
            pytest.param("[ab]", "a", True, id="class-first-choice"),
            pytest.param("[ab]", "b", True, id="class-second-choice"),
            pytest.param("[ab]", "c", False, id="class-rejects-other"),
            pytest.param("[ab]", "ab", False, id="class-matches-one-byte"),
            pytest.param("[^ab]", "c", True, id="negated-class-matches"),
            pytest.param("[^ab]", "a", False, id="negated-class-excludes-member"),
            pytest.param("[^ab]", "ab", False, id="negated-class-matches-one-byte"),
            pytest.param("[a-z]", "m", True, id="ascending-range-matches"),
            pytest.param("[a-z]", "M", False, id="ascending-range-is-case-sensitive"),
            pytest.param("[]", "a", False, id="empty-class-rejects-character"),
            pytest.param("[]", "]", False, id="empty-class-rejects-bracket"),
            pytest.param("[^]", "a", True, id="empty-negated-class-matches-character"),
            pytest.param("[^]", "]", True, id="empty-negated-class-matches-bracket"),
            pytest.param("[^]", "é", False, id="empty-negated-class-matches-one-byte"),
            pytest.param("[a-]", "]", True, id="trailing-hyphen-before-close"),
            pytest.param("[a-]", "^", True, id="trailing-hyphen-matches-caret"),
            pytest.param("[a-]", "_", True, id="trailing-hyphen-matches-underscore"),
            pytest.param("[a-]", "`", True, id="trailing-hyphen-matches-backtick"),
            pytest.param("[a-]", "a", True, id="trailing-hyphen-matches-bound"),
            pytest.param("[a-]", "-", False, id="trailing-hyphen-is-not-member"),
            pytest.param("[a-]", "b", False, id="trailing-hyphen-rejects-next-byte"),
            pytest.param("[-a]", "-", True, id="leading-hyphen-is-member"),
            pytest.param("[-a]", "a", True, id="leading-hyphen-matches-letter"),
            pytest.param("[-a]", "b", False, id="leading-hyphen-rejects-other"),
            pytest.param("[z-a]", "m", True, id="reverse-range-matches-middle"),
            pytest.param("[z-a]", "z", True, id="reverse-range-matches-start"),
            pytest.param("[z-a]", "A", False, id="reverse-range-is-case-sensitive"),
            # In Redis, ! is literal and ^ negates only immediately after [
            pytest.param("[!a]", "!", True, id="bang-is-literal"),
            pytest.param("[!a]", "a", True, id="bang-class-matches-letter"),
            pytest.param("[!a]", "b", False, id="bang-class-rejects-other"),
            pytest.param("[a^]", "^", True, id="caret-is-literal-in-class"),
            pytest.param("[a^]", "a", True, id="caret-class-matches-letter"),
            pytest.param("[a^]", "b", False, id="caret-class-rejects-other"),
            # Signed-char builds read the non-ASCII bound as a negative value.
            pytest.param("[a-é]", "b", False, id="signed-char-non-ascii-range-bound"),
            pytest.param("[\\]]", "]", True, id="escaped-closing-bracket-matches"),
            pytest.param("[\\]]", "a", False, id="escaped-closing-bracket-rejects-other"),
            # An unterminated class ends with the pattern.
            pytest.param("[a", "a", True, id="unterminated-class-matches"),
            pytest.param("[a", "b", False, id="unterminated-class-rejects-other"),
            # Escapes.
            pytest.param("\\*", "*", True, id="escaped-star-matches"),
            pytest.param("\\*", "a", False, id="escaped-star-is-literal"),
            pytest.param("\\?", "?", True, id="escaped-question-matches"),
            pytest.param("abc\\", "abc\\", True, id="trailing-backslash-is-literal"),
            pytest.param("abc\\", "abc", False, id="trailing-backslash-needs-character"),
            # Regex metacharacters stay literal.
            pytest.param(".", ".", True, id="dot-is-literal"),
            pytest.param(".", "a", False, id="dot-is-not-wildcard"),
            pytest.param("+", "+", True, id="plus-is-literal"),
            pytest.param("+", "a", False, id="plus-is-not-quantifier"),
            pytest.param("(", "(", True, id="open-paren-is-literal"),
            pytest.param("(", "a", False, id="open-paren-is-not-special"),
            pytest.param(")", ")", True, id="close-paren-is-literal"),
            pytest.param(")", "a", False, id="close-paren-is-not-special"),
            pytest.param("|", "|", True, id="pipe-is-literal"),
            pytest.param("|", "a", False, id="pipe-is-not-alternation"),
            pytest.param("$", "$", True, id="dollar-is-literal"),
            pytest.param("$", "a", False, id="dollar-is-not-anchor"),
            pytest.param("^", "^", True, id="caret-is-literal-outside-class"),
            pytest.param("^", "a", False, id="caret-is-not-anchor"),
            pytest.param("{2}", "{2}", True, id="braces-are-literal"),
            pytest.param("{2}", "22", False, id="braces-are-not-quantifier"),
            pytest.param("}", "}", True, id="closing-brace-is-literal"),
            # Matching is anchored to the whole channel.
            pytest.param("a", "ab", False, id="rejects-channel-suffix"),
            pytest.param("a", "xa", False, id="rejects-channel-prefix"),
            pytest.param("ab", "ab", True, id="matches-whole-channel"),
        ),
    )
    def test_matches(
        self,
        pattern: str,
        channel: str,
        expected: bool,
    ) -> None:
        assert _redis_glob_matches(pattern, channel) is expected

    def test_uses_independent_encodings(self) -> None:
        # Redis encodes the subscriber pattern and publisher channel separately.
        assert _redis_glob_matches("logs.é?", "logs.éa", "latin-1", "utf-8") is False
        assert _redis_glob_matches("logs.é?", "logs.éa", "latin-1", "latin-1") is True

    @pytest.mark.timeout(10)
    def test_pathological_pattern_finishes_quickly(self) -> None:
        assert _redis_glob_matches("*a*a*a*a*a*a*a*a*b", "a" * 5000) is False

    def test_aborts_on_deep_nesting(self) -> None:
        # Redis stops once `*` matching nests deeper than 1000.
        assert _redis_glob_matches("*a" * 1001, "a" * 2000) is False
