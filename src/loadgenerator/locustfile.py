#!/usr/bin/python
#
# Copyright 2020 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
## Adapted from Bank of Anthos v0.6.11 for the public Bank Waiting Room.
## https://github.com/GoogleCloudPlatform/bank-of-anthos/tree/v0.6.11/src/loadgenerator
"""
Exercises the frontend endpoints for the system
"""


import json
import logging
from contextlib import contextmanager
from string import ascii_letters, digits
from random import randint, random, choice, uniform

from gevent import sleep
from locust import HttpUser, task, between
from locust.exception import RescheduleTask, StopUser

from waiting_room import WaitingRoom, WaitingRoomError

MASTER_PASSWORD = "password"
# Share of visits made by a first-time visitor (signup) instead of a returning one (login).
NEW_VISITOR_RATIO = 0.3

TRANSACTION_ACCT_LIST = [str(randint(1111100000, 1111199999)) for _ in range(50)]

def signup_helper(user, username):
    """
    create a new user account in the system
    succeeds if token was returned
    """
    userdata = {"username":username,
                "password":MASTER_PASSWORD,
                "password-repeat":MASTER_PASSWORD,
                "firstname": username,
                "lastname":"TestAccount",
                "birthday":"01/01/2000",
                "timezone":"82",
                "address":"1021 Valley St",
                "city":"Seattle",
                "state":"WA",
                "zip":"98103",
                "ssn":"111-22-3333"}
    with user.bank_request("POST", "/signup", data=userdata) as response:
        for r_hist in response.history:
            if r_hist.cookies.get('token') is not None:
                response.success()
                logging.debug("created user = %s", username)
                return True

        response.failure("login failed")
        return False

def generate_username():
    """
    generates random 15 character
    alphanumeric username
    """
    return ''.join(choice(ascii_letters + digits) for _ in range(15))


class WebsiteUser(HttpUser):
    """
    One visitor slot. Each task run is one visit:
    arrive (through the waiting room) -> log in or sign up -> 1-2 transactions -> log out -> leave.
    wait_time is the time away before the next visit.
    """
    wait_time = between(5, 15)
    username = None

    def on_start(self):
        try:
            self.waiting_room = WaitingRoom(self.client, self.host, self.environment.events.request)
        except WaitingRoomError as error:
            logging.error("Invalid load generator configuration: %s", error)
            raise StopUser() from error

    @staticmethod
    def think():
        sleep(uniform(1, 3))

    @task
    def visit(self):
        try:
            # Landing on / sends an anonymous visitor to /login, queueing first if the room is closed.
            with self.bank_request("GET", "/") as response:
                if response.status_code != 200:
                    response.failure("landing page unavailable")
                    return
            self.think()

            if self.username is None or random() < NEW_VISITOR_RATIO:
                self.bank_request_page("/signup")
                self.think()
                username = generate_username()
                if not signup_helper(self, username):
                    return
                self.username = username
                # Fund the new account so later payments are covered.
                self.deposit(1000000)
            else:
                if not self.login():
                    return
            self.think()

            for _ in range(randint(1, 2)):
                choice((self.payment, self.deposit))()
                self.think()
                self.bank_request_page("/home")
                self.think()

            self.logout()
        finally:
            # Leave the site: the next visit is a fresh browser session with a new waiting-room ticket.
            self.client.cookies.clear()

    def bank_request_page(self, path):
        with self.bank_request("GET", path):
            pass

    def login(self):
        """
        sends POST request to /login with stored credentials
        succeeds if a token was returned
        """
        with self.bank_request("POST", "/login", data={"username": self.username,
                                                       "password": MASTER_PASSWORD}) as response:
            for r_hist in response.history:
                if r_hist.cookies.get('token') is not None:
                    response.success()
                    return True
            response.failure("login failed")
            return False

    def payment(self, amount=None):
        """
        POST to /payment, sending money to other account
        """
        if amount is None:
            amount = random() * 1000
        transaction = {"account_num": choice(TRANSACTION_ACCT_LIST),
                       "amount": amount,
                       "uuid": generate_username()}
        with self.bank_request("POST", "/payment", data=transaction) as response:
            if response.url is None or "failed" in response.url:
                response.failure("payment failed")

    def deposit(self, amount=None):
        """
        POST to /deposit, depositing external money into account
        """
        if amount is None:
            amount = random() * 1000
        acct_info = {"account_num": choice(TRANSACTION_ACCT_LIST),
                     "routing_num":"111111111"}
        transaction = {"account": json.dumps(acct_info),
                       "amount": amount,
                       "uuid": generate_username()}
        with self.bank_request("POST", "/deposit", data=transaction) as response:
            if response.url is None or "failed" in response.url:
                response.failure("deposit failed")

    def logout(self):
        """
        sends a /logout POST request
        fails if not logged in
        """
        with self.bank_request("POST", "/logout") as response:
            for r_hist in response.history:
                if r_hist.status_code > 200 and r_hist.status_code < 400:
                    response.success()
                    return
            response.failure("logout failed")

    @contextmanager
    def bank_request(self, method, path, **kwargs):
        try:
            with self.waiting_room.request(method, path, **kwargs) as response:
                yield response
        except WaitingRoomError as error:
            logging.warning("Bank navigation failed: %s", error)
            self.waiting_room.admission_needed = True
            raise RescheduleTask() from error
