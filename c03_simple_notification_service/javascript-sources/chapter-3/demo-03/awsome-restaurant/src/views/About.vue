<template>
  <div class="about">
    <label for="phone">Phone number</label>
    <input id="phone" v-model.trim="phone" placeholder="phone number" />
    <br />
    <label for="email">Email address</label>
    <input id="email" v-model.trim="email" placeholder="email address" />
    <br />
    <button type="button" @click="on_subscribe_click()">
      Subscribe
    </button>
    <button type="button" @click="on_enable_push_notifications_click()">
      Enable Push Notifications
    </button>
    <p>{{ subscribe_message }}</p>
  </div>
</template>

<script>
import store from "../store";
import { SnsCaller } from "../utils/sns_caller";
import { ON_SUBSCRIBE } from "../constants";

let sns_caller = new SnsCaller();

export default {
  name: "about",
  methods: {
    on_enable_push_notifications_click() {
      sns_caller.enablePushNotifications().catch(err => console.log(err));
      this.subscribe_message = "Push Notifications Enabled";
    },
    on_subscribe_click() {
      sns_caller.subscribe(this.phone, this.email).catch(err => console.log(err));
      store.commit(ON_SUBSCRIBE, {
        phone_number: this.phone,
        email: this.email
      });
      this.subscribe_message = "Check your email to confirm subscription";
    }
  },
  data: function() {
    return {
      phone: store.state.phone_number,
      email: store.state.email,
      subscribe_message: ""
    };
  }
};
</script>
