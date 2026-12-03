import pytest
import allure
from elbank.core.security import hash_password, verify_password
import secrets
import string



@pytest.fixture(scope="class")
def password():
    alphabet = string.ascii_letters + string.digits + string.punctuation
    return ''.join(secrets.choice(alphabet) for _ in range(16))


@pytest.fixture(scope="class")
def password_hash(password):
    return hash_password(password)


@allure.feature("Пароли")
@allure.story("Хэширование и верификация пароля")
class TestPasswords:
    @allure.title("Хэширование пароля")
    def test_hash_password(self, password, password_hash):
        assert password_hash
        assert isinstance(password_hash, str)
        assert password not in password_hash
    
    @allure.title("Верификация пароля")
    def test_verify_password(self, password, password_hash):
        assert verify_password(password, password_hash)
    
    @allure.title("Верификация другого пароля")
    def test_verify_other_password(self, password, password_hash):
        assert not verify_password(password[1:], password_hash)
    
    @allure.title("Верификация другим хэшем")
    def test_verify_password_with_other_hash(self, password, password_hash):
        assert not verify_password(password, hash_password("qwerty123"))
    
    @allure.title("Верификация одного пароля разными хэшами")
    def test_one_password_with_two_hash(self, password, password_hash):
        h2 = hash_password(password)
        assert password_hash != h2
        assert verify_password(password, password_hash)
        assert verify_password(password, h2)

    @allure.title("Ограничение длины пароля в байтах")
    def test_password_lenght(self):
        pass