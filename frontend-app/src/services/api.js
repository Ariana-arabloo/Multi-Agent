// آدرس پایه بک‌اند
export const BASE_URL = (
  import.meta.env.VITE_API_BASE_URL ||
  'http://127.0.0.1:8001/api/v1'
).replace(/\/+$/, '');


// ارسال درخواست ساخت پروژه
export const startNewProject = async (projectData = {}) => {

  const response = await fetch(`${BASE_URL}/projects`, {

    method: 'POST',

    headers: {
      'Content-Type': 'application/json',
    },

    body: JSON.stringify(projectData),

  });

  if (!response.ok) {

    throw new Error(
      `Failed to start project: ${response.status}`
    );

  }

  return response.json();

};


// دریافت آخرین وضعیت پروژه از دیتابیس
export const getProjectStatus = async (
  projectId,
  signal
) => {

  const response = await fetch(
    `${BASE_URL}/projects/${encodeURIComponent(projectId)}/status`,
    {
      method: 'GET',

      cache: 'no-store',

      signal,
    }
  );

  if (!response.ok) {

    const error = new Error(
      `Failed to load project status: ${response.status}`
    );

    error.status = response.status;

    throw error;

  }

  return response.json();

};


// دریافت آدرس استریم پروژه
export const getProjectStreamUrl = (projectId) => {

  return `${BASE_URL}/projects/${encodeURIComponent(projectId)}/stream`;

};