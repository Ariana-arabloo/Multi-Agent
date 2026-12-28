import { useEffect, useState } from 'react';

import { getProjectStreamUrl } from '../services/api';


// بررسی معتبر بودن شناسه
const isValidId = (value) => {

  if (typeof value === 'number') {
    return Number.isInteger(value) && value > 0;
  }

  return (
    typeof value === 'string' &&
    value.trim().length > 0
  );

};


// بررسی ساختار رویدادهای دریافتی
const isValidEvent = (event, projectId) => {

  if (
    !event ||
    typeof event !== 'object' ||
    Array.isArray(event)
  ) {
    return false;
  }

  // جلوگیری از پردازش رویداد پروژه دیگر
  if (
    event.project_id != null &&
    String(event.project_id) !== String(projectId)
  ) {
    return false;
  }

  switch (event.type) {

    case 'ACTION_REQUIRED':

      return (
        isValidId(event.project_id) &&
        isValidId(event.source_node) &&
        isValidId(event.target_node) &&
        isValidId(event.execution_state_id) &&
        event.status === 'Waiting_for_Human' &&
        typeof event.reason === 'string' &&
        event.reason.trim().length > 0
      );

    case 'RESUMED':

      return (
        isValidId(event.project_id) &&
        isValidId(event.execution_state_id) &&
        event.status === 'Running'
      );

    case 'CONNECTED':

      return true;

    default:

      // پشتیبانی از رویدادهای قبلی گره‌ها
      return (
        event.node_id != null &&
        typeof event.status === 'string'
      );

  }

};


// هوک مدیریت اتصال SSE
export const useSSE = (projectId, onEvent) => {

  const [connectionStatus, setConnectionStatus] =
    useState('idle');

  useEffect(() => {

    if (!projectId) {
      return;
    }

    const eventSource = new EventSource(
      getProjectStreamUrl(projectId)
    );

    let active = true;


    // اتصال موفق به سرور
    eventSource.onopen = () => {

      if (!active) return;

      setConnectionStatus('connected');

    };


    // دریافت رویدادهای بک‌اند
    eventSource.onmessage = (message) => {

      if (!active) return;

      let event;

      try {

        event = JSON.parse(message.data);

      } catch {

        console.warn('Invalid SSE JSON received');

        return;

      }

      // بررسی اعتبار رویداد
      if (!isValidEvent(event, projectId)) {

        console.warn('Invalid or unrelated SSE event');

        return;

      }

      // پیام اولیه اتصال
      if (event.type === 'CONNECTED') {

        setConnectionStatus('connected');

        return;

      }

      // نمایش رویدادها در محیط توسعه
      if (import.meta.env.DEV) {

        console.debug('SSE event received:', event);

      }

      // تحویل رویداد به کامپوننت
      onEvent(event);

    };


    // مدیریت قطع ارتباط
    eventSource.onerror = () => {

      if (!active) return;

      setConnectionStatus(
        eventSource.readyState === EventSource.CLOSED
          ? 'disconnected'
          : 'reconnecting'
      );

    };


    // پاک‌سازی اتصال قبلی
    return () => {

      active = false;

      eventSource.close();

    };

  }, [projectId, onEvent]);


  return {
    connectionStatus: projectId
      ? connectionStatus
      : 'idle',
  };

};