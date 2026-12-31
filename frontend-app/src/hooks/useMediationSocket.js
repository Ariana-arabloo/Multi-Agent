import {
  useEffect,
  useEffectEvent,
} from 'react';

import {
  BASE_URL,
  getProjectStatus,
} from '../services/api';


const WAITING = 'Waiting_for_Human';


// مدیریت WebSocket اختصاصی پنل داوری
export function useMediationSocket({
  projectId,
  executionStateId,
  enabled,
  onAlert,
  onEnd,
  onSync,
  onError,
}) {

  // استفاده از آخرین Callbackها بدون ایجاد اتصال مجدد
  const alertPanel = useEffectEvent(onAlert);

  const endPanel = useEffectEvent(onEnd);

  const sync = useEffectEvent(onSync);

  const report = useEffectEvent(onError);


  useEffect(() => {

    // فقط در صورت وجود داوری فعال اتصال ایجاد شود
    if (
      !enabled ||
      !projectId ||
      !executionStateId
    ) {
      return;
    }


    // ساخت آدرس WebSocket از آدرس بک‌اند
    const url = new URL(
      BASE_URL,
      window.location.origin
    );

    url.protocol = (
      url.protocol === 'https:'
        ? 'wss:'
        : 'ws:'
    );

    url.pathname =
      '/ws/projects/' +
      encodeURIComponent(projectId) +
      '/mediation';

    url.search = '';

    url.hash = '';


    // مدیریت چرخه عمر اتصال
    const controller = new AbortController();

    let socket;

    let timer;

    let stopped = false;

    let alerted = false;

    let attempts = 0;


    // بستن اتصال و آزادسازی منابع
    function stop() {

      stopped = true;

      clearTimeout(timer);

      controller.abort();

      if (
        socket &&
        socket.readyState < WebSocket.CLOSING
      ) {

        socket.close(1000);

      }

    }


    // اتصال مجدد هنگام قطع غیرمنتظره شبکه
    function retry() {

      if (stopped) return;

      report(
        executionStateId,
        'ارتباط پنل قطع شد. در حال تلاش مجدد…'
      );

      // افزایش تدریجی فاصله تلاش مجدد
      const delay = Math.min(
        1000 * 2 ** attempts,
        15000
      );

      attempts = Math.min(
        attempts + 1,
        4
      );

      timer = setTimeout(async () => {

        try {

          // بررسی مجدد وضعیت قبل از اتصال
          const state = await getProjectStatus(
            projectId,
            controller.signal
          );

          if (stopped) return;

          if (
            state.status !== WAITING ||
            String(
              state.conflict?.execution_state_id
            ) !== String(executionStateId)
          ) {

            stop();

            sync(
              executionStateId,
              state
            );

            return;

          }

          open();

        } catch (error) {

          if (stopped) return;

          // جلوگیری از تلاش مجدد غیرضروری
          if (
            [401, 403, 404].includes(error.status)
          ) {

            stop();

            endPanel(executionStateId);

          } else {

            retry();

          }

        }

      }, delay);

    }


    // ایجاد اتصال WebSocket
    function open() {

      if (stopped) return;

      const ws = new WebSocket(url.href);

      socket = ws;


      // اتصال موفق
      ws.onopen = () => {

        if (!stopped) {

          report(
            executionStateId,
            ''
          );

        }

      };


      // دریافت پیام‌های داوری
      ws.onmessage = ({ data }) => {

        if (
          stopped ||
          ws !== socket
        ) {
          return;
        }

        let event;

        try {

          event = JSON.parse(data);

        } catch {

          return;

        }


        // جلوگیری از دریافت رویداد پروژه یا فریز دیگر
        if (
          String(event?.project_id)
            !== String(projectId) ||

          String(event?.execution_state_id)
            !== String(executionStateId)
        ) {
          return;
        }


        // نمایش هشدار و پنل داوری
        if (
          event.type === 'MEDIATION_ALERT' &&
          !alerted
        ) {

          alerted = true;

          alertPanel(executionStateId);

        }


        // پایان داوری توسط یکی از کاربران
        if (
          event.type === 'CONFLICT_RESOLVED'
        ) {

          stop();

          endPanel(executionStateId);

        }

      };


      // مدیریت بسته شدن اتصال
      ws.onclose = ({ code }) => {

        if (
          stopped ||
          ws !== socket
        ) {
          return;
        }

        // جلوگیری از اتصال مجدد پس از پایان داوری
        if (
          [1000, 1008, 4000].includes(code)
        ) {

          stop();

          endPanel(executionStateId);

        } else {

          // قطع غیرمنتظره شبکه یا سرور
          retry();

        }

      };

    }


    // جلوگیری از اتصال اضافی در React StrictMode
    timer = setTimeout(open, 0);


    // پاک‌سازی هنگام تغییر وضعیت یا خروج از صفحه
    return stop;

  }, [
    enabled,
    projectId,
    executionStateId,
  ]);

}