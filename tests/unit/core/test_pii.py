import copy

import allure
import pytest

from elbank.core.pii import REDACTED, mask_pan, mask_phone, redact


@allure.feature("Маскировка ПДн")
class TestMaskPii:
    @allure.story("Маскировка номера")
    @allure.title("Телефон {phone_number}")
    @pytest.mark.parametrize(
        "phone_number, exp_mask",
        [
            pytest.param("+79528347723", "+7***7723", id="starts with plus 7"),
            pytest.param("89114320031", "+7***0031", id="starts with 8"),
            pytest.param("+3459348533", "+3***8533", id="other country code"),
            pytest.param("7 (921) 993-42-64", "+7***4264", id="other format"),
            pytest.param("+7999", "***", id="short number"),
            pytest.param("9219003212", "+9***3212", id="without country code"),
            pytest.param("", "***", id="empty"),
            pytest.param("   ", "***", id="only whitespaces"),
            pytest.param("%2B79991234567", "+7***4567", id="url code"),
        ],
    )
    def test_mask_phone(self, phone_number, exp_mask):
        assert mask_phone(phone_number) == exp_mask

    @allure.story("Маскировка номера")
    @allure.title("Номера карты {pan_number}")
    @pytest.mark.parametrize(
        "pan_number, exp_mask",
        [
            pytest.param("8424843957463912", "**** 3912", id="one string"),
            pytest.param("6642 3004 9438 0013", "**** 0013", id="splited by 4 digits"),
            pytest.param("6642-3004-9438-0013", "**** 0013", id="separated by 4 digits"),
            pytest.param("9983 6723", "**** 6723", id="short number"),
            pytest.param("723", "****", id="pan 3 digits"),
            pytest.param("", "****", id="empty"),
        ],
    )
    def test_mask_pan(self, pan_number, exp_mask):
        assert mask_pan(pan_number) == exp_mask


@allure.feature("Маскировка ПДн")
@allure.story("Очистка данных для логов и аудита (redact)")
class TestRedact:
    # --- Rule 1: secret keys are replaced by REDACTED -------------------------------

    @allure.title("Секретный ключ {key} заменяется на [REDACTED]")
    @pytest.mark.parametrize("key", ["password", "otp_code", "access_token", "cvv", "passport"])
    def test_secret_key_value_is_redacted(self, key):
        assert redact({key: "sensitive"}) == {key: REDACTED}

    # Key normalization is a separate rule: one logical key, many spellings.
    @allure.title("Ключ {key} нормализуется и считается секретным")
    @pytest.mark.parametrize("key", ["cardNumber", "card_number", "Card-Number", "CARDNUMBER"])
    def test_secret_key_is_matched_regardless_of_case_and_separators(self, key):
        assert redact({key: "2200123456781234"}) == {key: REDACTED}

    @allure.title("Секретный ключ со значением None остаётся None")
    def test_secret_key_with_none_value_stays_none(self):
        # None carries no secret, and keeping it shows "field was empty" in the log.
        assert redact({"password": None}) == {"password": None}

    # --- Rule 2: phone keys are masked, not redacted --------------------------------

    @allure.title("Ключ-телефон {key} маскируется")
    @pytest.mark.parametrize("key", ["phone", "new_phone", "recipientPhone"])
    def test_phone_key_value_is_masked(self, key):
        assert redact({key: "+79991234567"}) == {key: "+7***4567"}

    # --- Rule 3: PII inside free text is scrubbed -----------------------------------

    @allure.title("ПДн в тексте: {text}")
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            pytest.param("call +7 999 123-45-67 now", "call +7***4567 now", id="phone in text"),
            pytest.param(
                "paid by 2200123456781234", "paid by **** 1234", id="16-digit card in text"
            ),
            # 13-15 digits are masked only when the Luhn check passes: the pair below
            # differs in the last digit only, so it pins exactly that rule.
            pytest.param("card 4222222222222", "card **** 2222", id="13 digits luhn valid"),
            pytest.param("order 4222222222223", "order 4222222222223", id="13 digits luhn invalid"),
            pytest.param("nothing to hide", "nothing to hide", id="no pii"),
        ],
    )
    def test_pii_in_free_text_is_scrubbed(self, text, expected):
        assert redact(text) == expected

    @allure.title("Обычный ключ с ПДн в значении: значение очищается как текст")
    def test_regular_key_with_pii_in_value_is_scrubbed(self):
        # "comment" is neither secret nor phone key, so the value goes through text scrubbing.
        assert redact({"comment": "call 89991234567"}) == {"comment": "call +7***4567"}

    # --- Rule 4: recursion over containers, other types untouched -------------------

    @allure.title("Вложенные dict и list очищаются рекурсивно")
    def test_nested_structures_are_cleaned_recursively(self):
        payload = {
            "user": {"phone": "+79991234567", "credentials": [{"password": "qwerty"}]},
            "amount": 100,
        }

        result = redact(payload)

        assert result == {
            "user": {"phone": "+7***4567", "credentials": [{"password": REDACTED}]},
            "amount": 100,
        }

    @allure.title("Tuple превращается в list")
    def test_tuple_is_returned_as_list(self):
        assert redact(("a", "b")) == ["a", "b"]

    @allure.title("Значение {value!r} возвращается без изменений")
    @pytest.mark.parametrize("value", [42, 3.14, None, True])
    def test_non_container_non_string_is_returned_as_is(self, value):
        assert redact(value) is value

    # --- Rule 5: depth limit (boundary pair 20 / 21) ---------------------------------

    @staticmethod
    def _nest(leaf, levels):
        """Wrap ``leaf`` into ``levels`` dicts: {"n": {"n": ... leaf}}."""
        for _ in range(levels):
            leaf = {"n": leaf}
        return leaf

    @staticmethod
    def _dig(value, levels):
        for _ in range(levels):
            value = value["n"]
        return value

    # The private ``_depth`` argument is not used: the test drives the limit through
    # the public API with a really deep structure, as production data would.
    @allure.title("Лимит глубины: на уровне {levels} лист = {expected}")
    @pytest.mark.parametrize(
        ("levels", "expected"),
        [
            pytest.param(20, "leaf", id="last allowed level"),
            pytest.param(21, REDACTED, id="first level over limit"),
        ],
    )
    def test_values_deeper_than_limit_are_redacted(self, levels, expected):
        result = redact(self._nest("leaf", levels))

        assert self._dig(result, levels) == expected

    # --- Rule 6: the input is not mutated -------------------------------------------

    @allure.title("Исходный объект не изменяется")
    def test_input_is_not_mutated(self):
        payload = {"password": "qwerty", "items": [{"phone": "+79991234567"}]}
        snapshot = copy.deepcopy(payload)

        result = redact(payload)

        assert payload == snapshot
        assert result is not payload
