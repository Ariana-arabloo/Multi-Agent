import { useEffect, useState } from 'react';

import {
  getProjectStreamUrl,
  getProjectStatus,
} from '../services/api';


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


// اعتبارسنجی رویدادهای SSE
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

      return (
        event.node_id != null &&
        typeof event.status === 'string'
      );

  }

};


// هوک مدیریت اتصال و بازیابی وضعیت پروژه
export const useSSE = (projectId, onEvent) => {

  const [connectionStatus, setConnectionStatus] =
    useState('idle');

  const [syncError, setSyncError] = useState('');


  useEffect(() => {

    if (!projectId) {
      return;
    }

    let active = true;

    let controller = null;

    let hasConnected = false;


    // دریافت وضعیت ذخیره‌شده پروژه
    const syncProjectStatus = async () => {

      // لغو درخواست قبلی
      controller?.abort();

      const requestController = new AbortController();

      controller = requestController;

      try {

        const result = await getProjectStatus(
          projectId,
          requestController.signal
        );

        if (
          !active ||
          requestController.signal.aborted
        ) {
          return;
        }

        // جلوگیری از دریافت اطلاعات پروژه دیگر
        if (
          String(result.project_id) !== String(projectId)
        ) {
          return;
        }

        setSyncError('');

        onEvent({
          type: 'PROJECT_STATE',
          project_id: result.project_id,
          status: result.status,
          conflict: result.conflict ?? null,
        });

      } catch (error) {

        if (
          error.name === 'AbortError' ||
          !active
        ) {
          return;
        }

        if (error.status === 404) {

          setSyncError('پروژه موردنظر پیدا نشد.');

        } else {

          setSyncError(
            'بازیابی وضعیت پروژه با مشکل مواجه شد.'
          );

        }

      }

    };


    // ایجاد اتصال SSE
    const eventSource = new EventSource(
      getProjectStreamUrl(projectId)
    );


    // بازیابی وضعیت حتی اگر اتصال SSE با تأخیر برقرار شود
    const initialSyncTimer = setTimeout(() => {

      if (active && !hasConnected) {

        void syncProjectStatus();

      }

    }, 1500);


    // اتصال موفق به سرور
    eventSource.onopen = () => {

      if (!active) return;

      setConnectionStatus('connected');

    };


    // دریافت پیام‌های SSE
    eventSource.onmessage = (message) => {

      if (!active) return;

      let event;

      try {

        event = JSON.parse(message.data);

      } catch {

        console.warn('Invalid SSE JSON received');

        return;

      }

      if (!isValidEvent(event, projectId)) {

        console.warn('Invalid or unrelated SSE event');

        return;

      }


      // همگام‌سازی پس از اتصال اولیه یا اتصال مجدد
      if (event.type === 'CONNECTED') {

        hasConnected = true;

        clearTimeout(initialSyncTimer);

        setConnectionStatus('connected');

        void syncProjectStatus();

        return;

      }


      // جلوگیری از بازنویسی رویداد جدید با پاسخ قدیمی API
      if (
        event.type === 'ACTION_REQUIRED' ||
        event.type === 'RESUMED'
      ) {

        controller?.abort();

        setSyncError('');

      }


      // نمایش رویدادها در محیط توسعه
      if (import.meta.env.DEV) {

        console.debug('SSE event received:', event);

      }


      // انتقال رویداد به کامپوننت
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


    // پاک‌سازی اتصال و درخواست‌های قبلی
    return () => {

      active = false;

      clearTimeout(initialSyncTimer);

      controller?.abort();

      eventSource.close();

    };

  }, [projectId, onEvent]);


  return {

    connectionStatus: projectId
      ? connectionStatus
      : 'idle',

    syncError,

  };

};